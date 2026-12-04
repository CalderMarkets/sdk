"""Explicit same-thread synchronous access to one persistent async client.

No loop/thread runs between calls. Iterators require a with block; their
values and consumer bodies are delivered outside Runner.run. Existing
consume_request_snapshots callbacks stay outside; monitor_reads done predicates
run inside the busy Runner, must return bool and cannot reenter this client.
"""
import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator, Sequence
import inspect
import threading
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, cast

from .client import CalderClient
from .collection import ReadOutcome, collect_reads
from .monitoring import ReadSample, monitor_reads
from .stream_groups import StreamSample, group_request_snapshots
from .consumers import _close_observation, _correlate_snapshot, _open_stream
from .diagnostics import ExecutionResult
from .options import RequestOptions
from .polling import _Deadline
from .preparation import PreparedOperation
from .read_values import ReadValueEvent
from .snapshots import iter_request_snapshots
from .traversal import _positive_count
from .types.common import JSONValue, StreamTask
from .types.responses import StreamTaskResponse


if TYPE_CHECKING:
    from .testing import _ScriptedSyncFixture

T = TypeVar("T")


class CalderSyncClient:
    _client: CalderClient

    def __init__(self, endpoint: str, bearer_token: str, *, allow_loopback_http: bool = False):
        self._initialize_owner()

        async def initialize() -> None:
            self._client = CalderClient(endpoint, bearer_token, allow_loopback_http=allow_loopback_http)
            try:
                await self._client.__aenter__()
            except BaseException:
                try:
                    await self._client.close()
                except BaseException:
                    pass
                raise

        try:
            self._run(initialize)
        except BaseException:
            self._closed = True
            self._runner.close()
            raise

    def _initialize_owner(self) -> None:
        self._thread = threading.get_ident()
        self._busy = False
        self._closed = False
        self._adapters: set[_OwnedIterator[Any]] = set()
        self._check()
        self._runner = asyncio.Runner()
        self._fixture_owner: _ScriptedSyncFixture | None = None


    @classmethod
    def _from_scripted_fixture(cls, owner: "_ScriptedSyncFixture") -> "CalderSyncClient":
        client = cls.__new__(cls)
        owner._sync = client
        client._initialize_owner()
        client._fixture_owner = owner
        owner._loop = client._runner.get_loop()
        client._client = client._run(owner._fixture.__aenter__)
        return client

    def _check(self) -> None:
        if threading.get_ident() != self._thread:
            raise RuntimeError("Sync client belongs to its creating thread")
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError("Use CalderClient from a running event loop")
        if self._busy:
            raise RuntimeError("Sync client call is not reentrant")
        if self._closed:
            raise RuntimeError("Sync client is closed")

    def _run(self, create: Callable[[], Awaitable[T]]) -> T:
        self._check()
        self._busy = True
        try:
            async def invoke() -> T:
                return await create()
            loop = self._runner.get_loop()
            coroutine = invoke()
            try:
                return self._runner.run(coroutine)
            except BaseException:
                # Runner can reject before taking ownership. Never close a
                # coroutine already owned by a pending Task, even pre-step.
                if (inspect.getcoroutinestate(coroutine) == inspect.CORO_CREATED
                        and not any(task.get_coro() is coroutine for task in asyncio.all_tasks(loop))):
                    coroutine.close()
                raise
        finally:
            self._busy = False

    def __enter__(self) -> "CalderSyncClient":
        self._check()
        return self

    def __exit__(self, kind: Any, *details: Any) -> None:
        if self._fixture_owner is not None:
            self._fixture_owner._finish(details[0] if details else None)
            return
        try:
            self.close()
        except BaseException as cleanup:
            primary = details[0] if details else None
            if (kind is None or
                    (isinstance(cleanup, (asyncio.CancelledError, KeyboardInterrupt, SystemExit))
                     and not isinstance(primary, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)))):
                raise

    def close(self) -> None:
        if self._closed:
            if threading.get_ident() != self._thread:
                raise RuntimeError("Sync client belongs to its creating thread")
            return
        self._check()
        if self._fixture_owner is not None:
            self._fixture_owner._finish(None)
            return
        failures = list(self._close_adapters())
        try:
            self._run(self._client.close)
        except BaseException as error:
            failures.append(error)
        finally:
            self._closed = True
            try:
                self._runner.close()
            except BaseException as error:
                failures.append(error)
        if failures:
            # Finish every owner first; an ordinary earlier failure must not
            # hide a later cancellation or process interruption.
            failure = next((error for error in failures if isinstance(
                error, (asyncio.CancelledError, KeyboardInterrupt, SystemExit))), failures[0])
            raise failure

    def _close_adapters(self) -> tuple[BaseException, ...]:
        failures = []
        for adapter in tuple(self._adapters):
            try:
                adapter.close()
            except BaseException as error:
                failures.append(error)
        return tuple(failures)

    def observe_read_values(
        self, operations: Sequence[PreparedOperation], *, pointers: Sequence[str],
        done: Callable[[int, ExecutionResult], bool], interval: float, concurrency: int,
        timeout: float, max_samples: int, max_value_bytes: int, max_total_bytes: int,
        options: RequestOptions | None = None,
    ) -> "_OwnedIterator[ReadValueEvent]":
        from .read_values import observe_read_values
        self._check()
        context = observe_read_values(self._client, operations, pointers=pointers, done=done,
                                      interval=interval, concurrency=concurrency, timeout=timeout,
                                      max_samples=max_samples, max_value_bytes=max_value_bytes,
                                      max_total_bytes=max_total_bytes, options=options)
        def samples() -> AsyncGenerator[ReadValueEvent, None]:
            values = self._run(context.__aenter__)
            async def iterate() -> AsyncGenerator[ReadValueEvent, None]:
                try:
                    async for value in values:
                        yield value
                finally:
                    await context.aclose()
            return iterate()
        return _OwnedIterator(self, samples)

    def execute(self, prepared: PreparedOperation, *, options: RequestOptions | None = None) -> JSONValue:
        return self._run(lambda: self._client.execute(prepared, options=options))

    def execute_with_info(
        self, prepared: PreparedOperation, *, options: RequestOptions | None = None,
    ) -> ExecutionResult:
        return self._run(lambda: self._client.execute_with_info(prepared, options=options))


    def collect_reads(
        self, operations: Sequence[PreparedOperation], *, concurrency: int, timeout: float,
        options: RequestOptions | None = None,
    ) -> tuple[ReadOutcome, ...]:
        return self._run(lambda: collect_reads(self._client, operations, concurrency=concurrency,
                                               timeout=timeout, options=options))

    def monitor_reads(
        self, operations: Sequence[PreparedOperation], *, done: Callable[[int, ExecutionResult], bool],
        interval: float, concurrency: int, timeout: float, max_samples: int,
        options: RequestOptions | None = None,
    ) -> "_OwnedIterator[ReadSample]":
        self._check()
        context = monitor_reads(self._client, operations, done=done, interval=interval,
                                concurrency=concurrency, timeout=timeout, max_samples=max_samples, options=options)
        def samples() -> AsyncGenerator[ReadSample, None]:
            # Enter now, not on the first next: time before first demand also
            # consumes the absolute observation deadline. Enter sends no I/O.
            values = self._run(context.__aenter__)
            async def iterate() -> AsyncGenerator[ReadSample, None]:
                try:
                    async for value in values:
                        yield value
                finally:
                    await context.aclose()
            return iterate()
        return _OwnedIterator(self, samples)

    def group_request_snapshots(
        self, identities: Sequence[tuple[str, StreamTask, str]], *, timeout: float, max_snapshots: int,
        failure_policy: Literal["isolate", "fail_fast"],
    ) -> "_OwnedIterator[StreamSample]":
        self._check()
        context = group_request_snapshots(self._client, identities, timeout=timeout,
                                          max_snapshots=max_snapshots, failure_policy=failure_policy)
        def samples() -> AsyncGenerator[StreamSample, None]:
            values = self._run(context.__aenter__)
            async def iterate() -> AsyncGenerator[StreamSample, None]:
                try:
                    async for value in values:
                        yield value
                finally:
                    await context.aclose()
            return iterate()
        return _OwnedIterator(self, samples)

    def request_snapshots(
        self, account_id: str, task: StreamTask, request_key: str, *, max_snapshots: int, timeout: float,
    ) -> "_OwnedIterator[StreamTaskResponse]":
        self._check()
        _positive_count(max_snapshots)
        # Validation before I/O; observation time starts on context entry.
        _Deadline(timeout)
        async def snapshots(deadline: _Deadline) -> AsyncGenerator[StreamTaskResponse, None]:
            stream = await _open_stream(self._client, account_id, task, request_key, deadline)
            iterator = None
            failure = False
            try:
                iterator = iter_request_snapshots(
                    stream, max_snapshots=max_snapshots, timeout=deadline.remaining(),
                )
                async for snapshot in iterator:
                    _correlate_snapshot(snapshot, account_id, task, request_key)
                    yield snapshot
            except BaseException:
                failure = True
                raise
            finally:
                await _close_observation(iterator, stream, failure)
        def create() -> AsyncGenerator[StreamTaskResponse, None]:
            return snapshots(_Deadline(timeout))
        return _OwnedIterator(self, create)

    def consume_request_snapshots(
        self, account_id: str, task: StreamTask, request_key: str, callback: Callable[[StreamTaskResponse], None], *,
        max_snapshots: int, timeout: float,
    ) -> int:
        self._check()
        _positive_count(max_snapshots)
        if not callable(callback):
            raise TypeError("Snapshot callback required")
        deadline = _Deadline(timeout)
        completed = 0
        with self.request_snapshots(
            account_id, task, request_key, max_snapshots=max_snapshots, timeout=deadline.remaining(),
        ) as snapshots:
            for snapshot in snapshots:
                result = cast(Callable[[StreamTaskResponse], object], callback)(snapshot)
                if inspect.isawaitable(result):
                    if inspect.iscoroutine(result):
                        result.close()
                    raise TypeError("Sync snapshot callback must return None")
                if result is not None:
                    raise TypeError("Sync snapshot callback must return None")
                deadline.remaining()
                completed += 1
        return completed


class _OwnedIterator(Iterator[T], Generic[T]):
    def __init__(self, client: CalderSyncClient, create: Callable[[], AsyncGenerator[T, None]]):
        self._owner = client
        self._create = create
        self._iterator: AsyncGenerator[T, None] | None = None
        self._entered = False
        self._closed = False
        client._adapters.add(self)

    def __enter__(self) -> "_OwnedIterator[T]":
        self._owner._check()
        if self._entered or self._closed:
            raise RuntimeError("Iterator context cannot be reused")
        self._entered = True
        self._iterator = self._create()
        return self

    def __exit__(self, kind: Any, primary: BaseException | None, _tb: Any) -> None:
        try:
            self.close()
        except BaseException as cleanup:
            if (kind is None or
                    (isinstance(cleanup, (asyncio.CancelledError, KeyboardInterrupt, SystemExit))
                     and not isinstance(primary, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)))):
                raise

    def __next__(self) -> T:
        if not self._entered:
            raise RuntimeError("Use an explicit iterator context")
        if self._closed:
            raise StopIteration
        self._owner._check()
        assert self._iterator is not None
        try:
            iterator = self._iterator
            return self._owner._run(lambda: anext(iterator))
        except StopAsyncIteration:
            self.close()
            raise StopIteration from None
        except BaseException as primary:
            self.__exit__(type(primary), primary, None)
            raise

    def close(self) -> None:
        if self._closed:
            return
        self._owner._check()
        try:
            if self._iterator is not None:
                # Both owned factories create native async generators.
                self._owner._run(self._iterator.aclose)
        finally:
            self._closed = True
            self._owner._adapters.discard(self)
