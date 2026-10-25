"""Bounded scalar selections and per-input changes over native read monitoring."""
import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
import inspect
import math
from typing import TYPE_CHECKING, Any

from ._cohort import _PullContext, _finite
from .diagnostics import ExecutionResult
from .errors import CalderClientError
from .monitoring import monitor_reads
from .observations import ObservedValue
from .options import RequestOptions
from .preparation import PreparedOperation
from .testing import _encoded

if TYPE_CHECKING:
    from .client import CalderClient


class ReadValueSelectionError(ValueError):
    code = "selection"

    def __init__(self) -> None:
        super().__init__("Read scalar selection failed")


class _Selection:
    def __init__(self, pointers: Sequence[str], max_value_bytes: int, max_total_bytes: int):
        for limit in (max_value_bytes, max_total_bytes):
            if type(limit) is not int:
                raise TypeError("Integer selection budget required")
            if limit <= 0:
                raise ValueError("Positive selection budget required")
        selected = _finite(pointers)
        if not 1 <= len(selected) <= 16:
            raise ValueError("Bounded selection set required")
        paths = []
        seen: set[str] = set()
        for pointer in selected:
            if type(pointer) is not str:
                raise TypeError("String selector required")
            try:
                size = len(pointer.encode("utf-8"))
            except UnicodeError:
                raise ValueError("Invalid selector encoding") from None
            if not pointer.startswith("/") or size > 512 or pointer in seen:
                raise ValueError("Distinct bounded JSON Pointers required")
            parts = pointer[1:].split("/")
            if len(parts) > 16:
                raise ValueError("Bounded pointer depth required")
            for part in parts:
                cursor = 0
                while cursor < len(part):
                    if part[cursor] == "~":
                        if cursor + 1 == len(part) or part[cursor + 1] not in "01":
                            raise ValueError("Invalid pointer escape")
                        cursor += 1
                    cursor += 1
            paths.append(tuple(part.replace("~1", "/").replace("~0", "~") for part in parts))
            seen.add(pointer)
        self.paths = tuple(paths)
        self.value_limit = max_value_bytes
        self.total_limit = max_total_bytes

    def project(self, result: ExecutionResult) -> tuple[ObservedValue, ...]:
        if type(result) is not ExecutionResult:
            raise TypeError("ExecutionResult required")
        values = []
        total = 0
        for path in self.paths:
            value: Any = result.data
            present = True
            for part in path:
                if type(value) is dict:
                    if part not in value:
                        present = False
                        break
                    value = value[part]
                elif type(value) is list:
                    if (not part or any(c not in "0123456789" for c in part)
                            or (len(part) > 1 and part[0] == "0")):
                        raise ReadValueSelectionError()
                    # Compare decimal length/magnitude before conversion, even
                    # for a selector far beyond Python's integer digit limit.
                    ceiling = str(len(value))
                    if len(part) > len(ceiling) or (len(part) == len(ceiling) and part >= ceiling):
                        present = False
                        break
                    value = value[int(part)]
                elif type(value) in (str, int, float, bool, type(None)):
                    present = False
                    break
                else:
                    raise ReadValueSelectionError()
            if not present:
                values.append(ObservedValue(False, b""))
                continue
            if type(value) not in (str, int, float, bool, type(None)):
                raise ReadValueSelectionError()
            if type(value) is float and not math.isfinite(value):
                raise ReadValueSelectionError()
            try:
                encoded = _encoded(value)
            except (ValueError, TypeError, UnicodeError, OverflowError):
                raise ReadValueSelectionError() from None
            total += len(encoded)
            if len(encoded) > self.value_limit or total > self.total_limit:
                raise ReadValueSelectionError()
            values.append(ObservedValue(True, encoded))
        return tuple(values)


def select_read_values(result: ExecutionResult, pointers: Sequence[str], *,
                       max_value_bytes: int, max_total_bytes: int) -> tuple[ObservedValue, ...]:
    return _Selection(pointers, max_value_bytes, max_total_bytes).project(result)


@dataclass(frozen=True, slots=True)
class ReadValueChange:
    selector_index: int
    before: ObservedValue
    after: ObservedValue


@dataclass(frozen=True, slots=True)
class ReadValueEvent:
    index: int
    number: int
    initial: bool
    terminal: bool
    changes: tuple[ReadValueChange, ...] = field(repr=False)
    error: CalderClientError | ReadValueSelectionError | None = field(repr=False)


def observe_read_values(client: "CalderClient", operations: Sequence[PreparedOperation], *,
                        pointers: Sequence[str], done: Callable[[int, ExecutionResult], bool],
                        interval: float, concurrency: int, timeout: float, max_samples: int,
                        max_value_bytes: int, max_total_bytes: int,
                        options: RequestOptions | None = None) -> _PullContext[ReadValueEvent]:
    selection = _Selection(pointers, max_value_bytes, max_total_bytes)
    selected = _finite(operations)
    if len(selected) > 128:
        raise ValueError("Bounded read set required")
    if not callable(done):
        raise TypeError("Synchronous completion predicate required")
    pending: dict[int, tuple[tuple[ObservedValue, ...], bool] | ReadValueSelectionError] = {}
    previous: dict[int, tuple[ObservedValue, ...]] = {}

    def completed(index: int, result: ExecutionResult) -> bool:
        try:
            values = selection.project(result)
        except ReadValueSelectionError as error:
            pending[index] = error
            return True
        verdict = done(index, result)
        if inspect.isawaitable(verdict):
            if inspect.iscoroutine(verdict):
                verdict.close()
            raise TypeError("Completion predicate must return bool")
        if type(verdict) is not bool:
            raise TypeError("Completion predicate must return bool")
        pending[index] = (values, verdict)
        return verdict

    native = monitor_reads(client, selected, done=completed, interval=interval,
                           concurrency=concurrency, timeout=timeout, max_samples=max_samples,
                           options=options)

    async def iterate():
        try:
            async for sample in native:
                index = sample.outcome.index
                outcome = sample.outcome.value
                projection = pending.pop(index, None)
                error = outcome if isinstance(outcome, CalderClientError) else projection
                if isinstance(error, (CalderClientError, ReadValueSelectionError)):
                    previous.pop(index, None)
                    yield ReadValueEvent(index, sample.number, False, False, (), error)
                    continue
                assert isinstance(projection, tuple)
                values, terminal = projection
                before = previous.get(index)
                changes = tuple(ReadValueChange(slot, ObservedValue(False, b"") if before is None else before[slot], value)
                                for slot, value in enumerate(values) if before is None or value != before[slot])
                initial = before is None
                if terminal:
                    previous.pop(index, None)
                else:
                    previous[index] = values
                if initial or changes or terminal:
                    yield ReadValueEvent(index, sample.number, initial, terminal, changes, None)
        finally:
            pending.clear()
            previous.clear()

    class _ValueContext(_PullContext[ReadValueEvent]):
        async def __aenter__(self):
            await super().__aenter__()
            try:
                await native.__aenter__()
            except BaseException as primary:
                await self._close(primary)
                raise
            return self

        async def _close(self, primary):
            if self._closed:
                return
            failure = None
            try:
                # Native demand identity is checked in the CALLER task. Moving
                # this check into a shielded cleanup task would self-cancel and
                # drain a caller waiting for that same cleanup task.
                await super()._close(primary)
            except BaseException as error:
                failure = error
            try:
                await native._close(primary if primary is not None else failure)
            except BaseException as error:
                if failure is None or (isinstance(error, asyncio.CancelledError)
                                       and not isinstance(failure, asyncio.CancelledError)):
                    failure = error
            finally:
                pending.clear()
                previous.clear()
            if failure is not None:
                raise failure

    return _ValueContext(iterate)
