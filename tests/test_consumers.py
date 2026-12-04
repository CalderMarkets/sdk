"""Serial callback ownership and cooperative deadline boundaries."""
import asyncio
import json

import pytest

from calder_markets import CalderPollingTimeout, consume_request_changes, consume_request_snapshots
from conftest import StreamConnection, text_frame
from test_response_consumption import request_snapshot


def connection(count=3):
    return StreamConnection([text_frame(json.dumps({"contract_version": 4, "kind": "snapshot", "request": request_snapshot()})) for _ in range(count)])


@pytest.mark.asyncio
async def test_ordered_backpressure_completed_count_and_client_not_owned(client, sessions):
    async with client:
        wire = connection()
        sessions[0].connections.append(wire)
        seen = []
        async def callback(snapshot):
            seen.append((snapshot["request_key"], wire.receive_count))
            await asyncio.sleep(0)
            assert wire.receive_count == len(seen)
        assert await consume_request_snapshots(client, "acct", "ordinary_order", "original", callback, max_snapshots=3, timeout=1) == 3
        assert seen == [("original", 1), ("original", 2), ("original", 3)]
        assert wire.closed and not sessions[0].closed
        assert len(sessions[0].sockets) == 1 and not sessions[0].sent


@pytest.mark.asyncio
async def test_callback_exception_primary_even_when_cleanup_fails(client, sessions):
    class CallbackError(Exception):
        pass
    original = CallbackError("caller-specific")
    class FailingClose(StreamConnection):
        async def close(self):
            await super().close()
            raise ValueError("cleanup")
    async with client:
        wire = FailingClose(connection().frames)
        sessions[0].connections.append(wire)
        async def callback(snapshot):
            raise original
        with pytest.raises(CallbackError) as caught:
            await consume_request_snapshots(client, "acct", "ordinary_order", "original", callback, max_snapshots=3, timeout=1)
        assert caught.value is original
        assert wire.closed and wire.receive_count == 1 and not sessions[0].closed


@pytest.mark.asyncio
@pytest.mark.parametrize("consumer", [consume_request_snapshots, consume_request_changes])
async def test_cancellation_during_failure_close_propagates(client, sessions, consumer):
    close_started = asyncio.Event()
    release_close = asyncio.Event()
    original = LookupError("callback failed before cleanup")
    callbacks = []

    class BlockingClose(StreamConnection):
        async def close(self):
            close_started.set()
            await release_close.wait()
            await super().close()

    async def callback(snapshot):
        callbacks.append(snapshot)
        raise original

    async with client:
        wire = BlockingClose(connection().frames)
        sessions[0].connections.append(wire)
        options = {"paths": [("worker",)]} if consumer is consume_request_changes else {}
        task = asyncio.create_task(consumer(client, "acct", "ordinary_order", "original", callback,
                                            max_snapshots=3, timeout=10, **options))
        try:
            await asyncio.wait_for(close_started.wait(), 1)
            assert len(callbacks) == 1
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert task.cancelled()
            assert wire.receive_count == 1 and not wire.closed
            assert len(sessions[0].sockets) == 1 and not sessions[0].sent
            assert not sessions[0].closed
        finally:
            release_close.set()
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await wire.close()


@pytest.mark.asyncio
async def test_deadline_during_callback_cancels_and_awaits_its_cleanup(client, sessions):
    async with client:
        wire = connection()
        sessions[0].connections.append(wire)
        cleanup = []
        async def callback(snapshot):
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                cleanup.append("done")
        with pytest.raises(CalderPollingTimeout):
            await consume_request_snapshots(client, "acct", "ordinary_order", "original", callback, max_snapshots=3, timeout=.02)
        assert cleanup == ["done"] and wire.closed and wire.receive_count == 1


@pytest.mark.asyncio
async def test_caller_cancellation_propagates_and_closes_stream(client, sessions):
    async with client:
        wire = connection()
        sessions[0].connections.append(wire)
        entered = asyncio.Event()
        async def callback(snapshot):
            entered.set()
            await asyncio.Event().wait()
        task = asyncio.create_task(consume_request_snapshots(client, "acct", "ordinary_order", "original", callback, max_snapshots=3, timeout=1))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert wire.closed and wire.receive_count == 1 and not sessions[0].closed


@pytest.mark.asyncio
async def test_late_noncooperative_open_is_closed_without_callback(client, monkeypatch):
    closed = []
    called = []
    class LateStream:
        async def close(self):
            closed.append(True)
    async def stream(*args):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return LateStream()
    monkeypatch.setattr(client, "stream", stream)
    async def callback(snapshot):
        called.append(snapshot)
    with pytest.raises(CalderPollingTimeout):
        await consume_request_snapshots(client, "acct", "ordinary_order", "original", callback, max_snapshots=1, timeout=.01)
    assert closed == [True] and not called


@pytest.mark.asyncio
async def test_invalid_bounds_fail_before_stream_open(client, sessions):
    async with client:
        async def callback(snapshot):
            raise AssertionError("not called")
        for count, timeout in ((0, 1), (True, 1), (1, 0), (1, float("inf"))):
            with pytest.raises(ValueError):
                await consume_request_snapshots(client, "acct", "ordinary_order", "original", callback, max_snapshots=count, timeout=timeout)
        assert not sessions[0].sockets


@pytest.mark.asyncio
@pytest.mark.parametrize("cleanup_failure", [False, True])
async def test_wrong_key_rejected_before_async_callback_and_owned_cleanup_is_exact(client, sessions, cleanup_failure, monkeypatch):
    from calder_markets import CalderClientError, CalderStreamError
    class CleanupFailure(Exception):
        pass
    class Wire(StreamConnection):
        async def close(self):
            await super().close()
            if cleanup_failure:
                raise CleanupFailure("cleanup-only")
    from calder_markets import consumers
    original = consumers.iter_request_snapshots
    finalized = []
    async def tracked(*args, **kwargs):
        iterator = original(*args, **kwargs)
        try:
            async for snapshot in iterator:
                yield snapshot
        finally:
            await iterator.aclose()
            finalized.append(iterator.ag_frame is None)
    monkeypatch.setattr(consumers, "iter_request_snapshots", tracked)
    value = request_snapshot()
    value["request_key"] = "misrouted-private-reference"
    seen = []
    async def callback(snapshot):
        seen.append(snapshot)
    async with client:
        wire = Wire([text_frame(json.dumps({"contract_version": 4, "kind": "snapshot", "request": value}))])
        sessions[0].connections.append(wire)
        with pytest.raises(CalderStreamError) as caught:
            await consume_request_snapshots(client, "acct", "ordinary_order", "requested-private-reference", callback,
                                            max_snapshots=2, timeout=1)
        assert isinstance(caught.value, (CalderClientError, ConnectionError)) and caught.value.status is None
        public = str(caught.value) + repr(caught.value) + repr(vars(caught.value))
        assert "misrouted" not in public and "requested" not in public and "cleanup-only" not in public
        assert caught.value.__cause__ is None and caught.value.__context__ is None
        assert finalized == [True]
        assert not seen and wire.receive_count == wire.close_count == 1 and wire.closed
        assert len(sessions[0].sockets) == 1 and not sessions[0].sent and not sessions[0].closed



class _ObservationCleanupFailure(BaseException):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("cleanup_type", [ValueError, _ObservationCleanupFailure])
@pytest.mark.parametrize("primary_type", [None, LookupError, asyncio.CancelledError])
async def test_observation_stream_cleanup_preserves_only_existing_primary(cleanup_type, primary_type):
    from calder_markets.consumers import _close_observation
    cleanup = cleanup_type("cleanup-only")
    primary = None if primary_type is None else primary_type("original")
    events = []

    class Stream:
        async def close(self):
            events.append("stream")
            raise cleanup

    async def observe():
        try:
            if primary is not None:
                raise primary
        finally:
            await _close_observation(None, Stream(), failure=primary is not None)

    expected = cleanup if primary is None else primary
    with pytest.raises(type(expected)) as caught:
        await observe()
    assert caught.value is expected and caught.value.__context__ is None
    assert events == ["stream"]


@pytest.mark.asyncio
@pytest.mark.parametrize("iterator_type", [ValueError, _ObservationCleanupFailure])
@pytest.mark.parametrize("stream_type", [ValueError, _ObservationCleanupFailure])
@pytest.mark.parametrize("failure", [False, True])
async def test_observation_iterator_failure_still_closes_stream(iterator_type, stream_type, failure):
    from calder_markets.consumers import _close_observation
    iterator_error = iterator_type("iterator-close")
    stream_error = stream_type("stream-close")
    primary = LookupError("original")
    events = []

    class Iterator:
        async def aclose(self):
            events.append("iterator")
            raise iterator_error

    class Stream:
        async def close(self):
            events.append("stream")
            raise stream_error

    async def observe():
        try:
            if failure:
                raise primary
        finally:
            await _close_observation(Iterator(), Stream(), failure=failure)

    expected = primary if failure else iterator_error
    with pytest.raises(type(expected)) as caught:
        await observe()
    assert caught.value is expected and caught.value.__context__ is None
    assert events == ["iterator", "stream"]


@pytest.mark.asyncio
@pytest.mark.parametrize("interrupt_type", [asyncio.CancelledError, KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("phase", ["iterator", "stream", "stream_after_iterator_failure"])
@pytest.mark.parametrize("failure", [False, True])
async def test_observation_fresh_cleanup_interrupt_always_surfaces(interrupt_type, phase, failure):
    from calder_markets.consumers import _close_observation
    interrupt = interrupt_type("fresh-cleanup-interrupt")
    events = []

    class Iterator:
        async def aclose(self):
            events.append("iterator")
            if phase == "iterator":
                raise interrupt
            if phase == "stream_after_iterator_failure":
                raise _ObservationCleanupFailure("iterator-close")

    class Stream:
        async def close(self):
            events.append("stream")
            if phase != "iterator":
                raise interrupt
            raise _ObservationCleanupFailure("stream-close")

    async def observe():
        try:
            if failure:
                raise LookupError("original")
        finally:
            await _close_observation(Iterator(), Stream(), failure=failure)

    # Catch in this same coroutine: process-control exceptions never escape a task.
    with pytest.raises(interrupt_type) as caught:
        await observe()
    assert caught.value is interrupt
    assert events == ["iterator", "stream"]
