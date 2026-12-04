"""Explicit bounded observation, shared with pull-based retained readers."""
import asyncio
from asyncio import timeout as timeout_scope
from collections.abc import Awaitable, Callable, Collection
import inspect
import math
import time
from typing import Any, Protocol, TypeVar

from .errors import CalderPollingTimeout
from .types.common import ReadTask

T = TypeVar("T")


def _positive(value: float, label: str) -> None:
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
        raise ValueError("Positive finite " + label + " required")


class _Deadline:
    """No persistent timer: cancellation exists only during an awaited read."""

    def __init__(self, timeout: float):
        _positive(timeout, "observation timeout")
        self.end = time.monotonic() + timeout

    def remaining(self) -> float:
        remaining = self.end - time.monotonic()
        if remaining <= 0:
            raise CalderPollingTimeout()
        return remaining

    async def read(self, read: Callable[[], Awaitable[T]]) -> T:
        scope = timeout_scope(self.remaining())
        try:
            async with scope:
                result = await read()
        except TimeoutError:
            if not scope.expired():
                # An independent reader timeout is not our deadline.
                raise
        else:
            self.remaining()
            return result
        raise CalderPollingTimeout()


async def observe_read(
    read: Callable[[], Awaitable[T]],
    *,
    done: Callable[[T], bool],
    timeout: float,
    interval: float = 1.0,
) -> T:
    """Return the exact result selected by a synchronous caller predicate.

    Supply a read-only callable: generic callable purity cannot be enforced.
    One read is in flight; only successful nonterminal reads lead to another.
    The total deadline includes processing; CPU-bound predicates cannot be
    preempted. Independent reader/predicate failures propagate without retry.
    """
    _positive(interval, "read interval")
    if not callable(read) or not callable(done):
        raise TypeError("Caller-supplied reader and predicate required")
    deadline = _Deadline(timeout)
    while True:
        result = await deadline.read(read)
        selected = done(result)
        if inspect.isawaitable(selected):
            if inspect.iscoroutine(selected):
                selected.close()
            raise TypeError("Completion predicate must return bool")
        if type(selected) is not bool:
            raise TypeError("Completion predicate must return bool")
        remaining = deadline.remaining()
        if selected:
            return result
        await asyncio.sleep(min(interval, remaining))


class RetainedReader(Protocol):
    async def read(self, account_id: str, task: ReadTask, request_key: str) -> Any: ...


async def wait_for_request(
    client: RetainedReader,
    account_id: str,
    task: ReadTask,
    request_key: str,
    *,
    terminal_states: Collection[str],
    status: Callable[[Any], str | None],
    timeout: float,
    interval: float = 1.0,
) -> Any:
    """Observe an original request key with explicit caller-selected labels."""
    from .preparation import prepare_operation
    prepare_operation("read_request", path_parameters={"account_id": account_id, "task": task, "request_key": request_key})
    _positive(timeout, "observation timeout")
    _positive(interval, "read interval")
    if isinstance(terminal_states, str):
        raise ValueError("Supply a collection of terminal labels")
    selected = frozenset(terminal_states)
    if not selected or any(not isinstance(label, str) or not label for label in selected):
        raise ValueError("Nonempty terminal labels required")
    if not callable(status):
        raise TypeError("A caller-supplied status selector is required")
    return await observe_read(
        lambda: client.read(account_id, task, request_key),
        done=lambda result: status(result) in selected,
        timeout=timeout, interval=interval,
    )

