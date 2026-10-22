"""Progressive observations of explicit original common/timed prepared reads."""
import asyncio
from collections.abc import AsyncGenerator, Callable, Sequence
from dataclasses import dataclass, field
import inspect
import time
from typing import TYPE_CHECKING

from ._cohort import _Cohort, _PullContext
from .collection import ReadOutcome, _read_inputs, _read_one
from .diagnostics import ExecutionResult
from .errors import CalderClientError
from .options import RequestOptions
from .polling import _Deadline, _positive
from .preparation import PreparedOperation
from .traversal import _positive_count

if TYPE_CHECKING:
    from .client import CalderClient


@dataclass(frozen=True, slots=True)
class ReadSample:
    outcome: ReadOutcome = field(repr=False)
    number: int


def monitor_reads(client: "CalderClient", operations: Sequence[PreparedOperation], *,
                  done: Callable[[int, ExecutionResult], bool], interval: float,
                  concurrency: int, timeout: float, max_samples: int,
                  options: RequestOptions | None = None) -> _PullContext[ReadSample]:
    """Deliver every success including terminal samples; surface failures once.

    done is caller policy, not a built-in interpretation of server state. It
    executes in the running loop, must return an actual bool, and cannot use
    the same sync client reentrantly. The client remains borrowed.
    """
    selected, settings = _read_inputs(operations, options, connection=False)
    _positive_count(concurrency)
    _positive_count(max_samples)
    _positive(interval, "read interval")
    _positive(timeout, "observation timeout")
    if not callable(done):
        raise TypeError("Synchronous completion predicate required")

    async def iterate(deadline: _Deadline) -> AsyncGenerator[ReadSample, None]:
        numbers = [0] * len(selected)
        due = [0.0] * len(selected)
        async def work(index: int) -> tuple[ReadOutcome, float]:
            delay = due[index] - time.monotonic()
            if delay > 0:
                await deadline.read(lambda: asyncio.sleep(delay))
            result = await _read_one(client, selected[index], index, settings, deadline)
            return result, time.monotonic()
        owner = _Cohort(len(selected), concurrency, deadline, work)
        primary: BaseException | None = None
        try:
            for _ in range(max_samples):
                if owner.exhausted:
                    return
                index, (outcome, completed) = await owner.next()
                terminal = isinstance(outcome.value, CalderClientError)
                if not terminal:
                    assert isinstance(outcome.value, ExecutionResult)
                    verdict = done(index, outcome.value)
                    if inspect.isawaitable(verdict):
                        if inspect.iscoroutine(verdict):
                            verdict.close()
                        raise TypeError("Completion predicate must return bool")
                    if type(verdict) is not bool:
                        raise TypeError("Completion predicate must return bool")
                    terminal = verdict
                deadline.remaining()
                numbers[index] += 1
                if not terminal:
                    due[index] = completed + interval
                    owner.repeat(index)
                yield ReadSample(outcome, numbers[index])
        except BaseException as error:
            primary = None if isinstance(error, GeneratorExit) else error
            raise
        finally:
            await owner.close(primary)

    def create() -> AsyncGenerator[ReadSample, None]:
        return iterate(_Deadline(timeout))
    return _PullContext(create)
