"""Private finite task ownership; no timeout scope surrounds a consumer yield."""
import asyncio
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from typing import Any, Generic, TypeVar

from .polling import _Deadline
from .traversal import _positive_count

T = TypeVar("T")


def _finite(values: Sequence[T]) -> tuple[T, ...]:
    if isinstance(values, (str, bytes)) or not isinstance(values, Sequence):
        raise TypeError("Finite input sequence required")
    return tuple(values[index] for index in range(len(values)))


async def _cleanup(actions: Sequence[Callable[[], Awaitable[None]]], primary: BaseException | None) -> None:
    """Attempt every close, drain despite caller cancellation, retain precedence.

    Only the cleanup task is shielded. Consumer work and owned I/O are never
    shielded. A new caller cancellation beats an ordinary primary/close error.
    """
    remaining = iter(actions)
    failures: list[BaseException] = []

    async def finish() -> list[BaseException]:
        for action in remaining:
            try:
                await action()
            except BaseException as error:
                failures.append(error)
        return failures

    task = asyncio.create_task(finish())
    interrupted: asyncio.CancelledError | None = None
    while True:
        try:
            failures = await asyncio.shield(task)
            break
        except asyncio.CancelledError as error:
            if interrupted is None:
                interrupted = error
            if task.cancelled():
                # A terminal owned task cannot be shielded again. Drain the
                # shared remainder once here, without replay or a new task.
                failures = await finish()
                break
    if isinstance(primary, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
        return
    if interrupted is not None:
        raise interrupted
    cancellation = next((e for e in failures if isinstance(e, asyncio.CancelledError)), None)
    if cancellation is not None:
        raise cancellation
    interruption = next((e for e in failures if isinstance(e, (KeyboardInterrupt, SystemExit))), None)
    if interruption is not None:
        raise interruption
    if primary is None and failures:
        raise failures[0]


class _Cohort(Generic[T]):
    """One executing or ready task per admitted index, bounded by slots.

    Ready callbacks append once. Delivered indices relinquish their slot;
    repeat admission goes behind waiting siblings, including not-yet-started
    inputs. No producer can rearm itself while a consumer is paused.
    """
    def __init__(self, size: int, concurrency: int, deadline: _Deadline,
                 work: Callable[[int], Awaitable[T]]):
        _positive_count(concurrency)
        self.deadline = deadline
        self._limit = concurrency
        self._work = work
        self._waiting = deque(range(size))
        self._queued = set(range(size))
        self._tasks: dict[int, asyncio.Task[T]] = {}
        self._ready: deque[int] = deque()
        self._wake = asyncio.Event()
        self._closed = False
        self.attempted: set[int] = set()

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def exhausted(self) -> bool:
        return not self._waiting and not self._tasks

    def repeat(self, index: int) -> None:
        if self._closed or index in self._tasks or index in self._queued:
            raise RuntimeError("Invalid input rearm")
        self._waiting.append(index)
        self._queued.add(index)

    def _admit(self) -> None:
        while self._waiting and len(self._tasks) < self._limit:
            self.deadline.remaining()
            index = self._waiting.popleft()
            self._queued.remove(index)
            # The coroutine body is entered only by the owned task. A task
            # creation failure does not leave a detached coroutine object.
            async def invoke(position: int = index) -> T:
                return await self._work(position)
            coroutine = invoke()
            try:
                task = asyncio.create_task(coroutine)
            except BaseException:
                coroutine.close()
                raise
            self._tasks[index] = task
            self.attempted.add(index)
            def completed(_task: asyncio.Task[T], position: int = index) -> None:
                if not self._closed:
                    self._ready.append(position)
                    self._wake.set()
            task.add_done_callback(completed)

    async def next(self) -> tuple[int, T]:
        if self._closed:
            raise RuntimeError("Task owner is closed")
        if self.exhausted:
            raise StopAsyncIteration
        self.deadline.remaining()
        self._admit()
        while not self._ready:
            self._wake.clear()
            await self.deadline.read(self._wake.wait)
        self.deadline.remaining()
        index = self._ready.popleft()
        task = self._tasks.pop(index)
        return index, task.result()

    async def close(self, primary: BaseException | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        tasks = tuple(self._tasks.values())
        self._tasks.clear()
        self._waiting.clear()
        self._queued.clear()
        self._ready.clear()
        for task in tasks:
            if not task.done():
                task.cancel()
        async def drain() -> None:
            if tasks:
                results = await asyncio.gather(*tasks, return_exceptions=True)
                # Child cancellations requested above are expected. Ordinary
                # cleanup/programmer failures are not silently discarded.
                for result in results:
                    if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                        raise result
        await _cleanup((drain,), primary)


class _PullContext(Generic[T]):
    """Single-use, demand-serialized async iterator owning a native generator."""
    def __init__(self, create: Callable[[], AsyncGenerator[T, None]]):
        self._create = create
        self._iterator: AsyncGenerator[T, None] | None = None
        self._entered = False
        self._closed = False
        self._ended = False
        self._busy = False
        self._demand: asyncio.Task[Any] | None = None

    async def __aenter__(self) -> "_PullContext[T]":
        if self._entered or self._closed:
            raise RuntimeError("Observation context cannot be reused")
        self._entered = True
        self._iterator = self._create()
        return self

    async def __aexit__(self, _kind: object, primary: BaseException | None, _tb: object) -> None:
        await self._close(primary)

    def __aiter__(self) -> "_PullContext[T]":
        return self

    async def __anext__(self) -> T:
        if not self._entered or self._closed:
            raise RuntimeError("Use an active observation context")
        if self._ended:
            raise StopAsyncIteration
        if self._busy:
            raise RuntimeError("Observation demand is not reentrant")
        assert self._iterator is not None
        self._busy = True
        self._demand = asyncio.current_task()
        try:
            return await anext(self._iterator)
        except StopAsyncIteration:
            self._ended = True
            raise
        except BaseException as primary:
            await self._close(primary)
            raise
        finally:
            self._busy = False
            self._demand = None

    async def _close(self, primary: BaseException | None) -> None:
        if self._closed:
            return
        self._closed = True
        demand = self._demand
        actions: list[Callable[[], Awaitable[None]]] = []
        if demand is not None and demand is not asyncio.current_task():
            # A pending anext may have been scheduled by the caller. Closing
            # owns that outstanding demand, never a delivered consumer body.
            if not demand.done():
                demand.cancel()
            async def drain_demand() -> None:
                result: object
                result, = await asyncio.gather(demand, return_exceptions=True)
                if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                    raise result
            actions.append(drain_demand)
        if self._iterator is not None:
            actions.append(self._iterator.aclose)
        await _cleanup(tuple(actions), primary)

    async def aclose(self) -> None:
        await self._close(None)
