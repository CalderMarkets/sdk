"""Same-thread Runner ownership, sync callbacks and context-only pull readers."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import asyncio
import json
import threading
import time
from unittest.mock import patch

import pytest

from calder_markets import CalderSyncClient, CalderPollingTimeout, prepare_operation
from conftest import Reply, StreamConnection, text_frame
from test_preparation import READ
from test_response_consumption import request_snapshot


def scripted(session):
    original = session.request
    session.request = lambda method, url, *, json, allow_redirects, **kw: original(method, url, json=json, allow_redirects=allow_redirects)
    return session


def snapshots(session, count=3):
    wire = StreamConnection([text_frame(json.dumps({"contract_version": 4, "kind": "snapshot", "request": request_snapshot()})) for _ in range(count)])
    session.connections.append(wire)
    return wire


def test_persistent_loop_direct_and_context_ownership_repeat_close(sessions):
    client = CalderSyncClient("https://scoped.invalid", "synthetic")
    session = scripted(sessions[0])
    session.replies.extend([Reply(request_receipt("acct", "ordinary_order", "original")), Reply(request_receipt("acct", "ordinary_order", "original"))])
    prepared = prepare_operation(READ, path_parameters={**{"account_id": "acct", "request_key": "original"}, "task": "ordinary_order"})
    loop = client._runner.get_loop()
    with client:
        assert client.execute(prepared) == receipt_for(prepared)
        assert client.execute_with_info(prepared).status_code == 200
        assert client._runner.get_loop() is loop
    client.close()
    assert session.closed and loop.is_closed() and session.close_count == 1
    with pytest.raises(RuntimeError, match="closed"):
        client.execute(prepared)


@pytest.mark.asyncio
async def test_running_loop_rejected_before_session_construction(sessions):
    with pytest.raises(RuntimeError, match="running event loop"):
        CalderSyncClient("https://scoped.invalid", "synthetic")
    assert not sessions


def test_cross_thread_and_reentrant_calls_reject_without_scheduling(sessions):
    client = CalderSyncClient("https://scoped.invalid", "synthetic")
    failures = []
    def wrong_thread():
        try:
            client.close()
        except RuntimeError as error:
            failures.append(str(error))
    worker = threading.Thread(target=wrong_thread)
    worker.start()
    worker.join()
    assert failures == ["Sync client belongs to its creating thread"]
    async def nested():
        # Running-loop rejection happens before a second coroutine is created.
        with pytest.raises(RuntimeError):
            client._run(lambda: asyncio.sleep(0))
    client._run(nested)
    client.close()


def test_partial_initialization_and_close_failure_release_runner(sessions, monkeypatch):
    from calder_markets.client import CalderClient
    original = CalderClient.__aenter__
    async def partial(self):
        await original(self)
        raise ValueError("init")
    with patch.object(CalderClient, "__aenter__", partial):
        with pytest.raises(ValueError, match="init"):
            CalderSyncClient("https://scoped.invalid", "synthetic")
    assert sessions[0].closed
    client = CalderSyncClient("https://scoped.invalid", "synthetic")
    loop = client._runner.get_loop()
    async def failed_close():
        raise RuntimeError("close-failure")
    monkeypatch.setattr(client._client, "close", failed_close)
    with pytest.raises(RuntimeError, match="close-failure"):
        client.close()
    assert loop.is_closed()
    client.close()


def test_snapshot_iterator_requires_context_and_closes_on_break_and_client_close(sessions):
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = sessions[0]
        wire = snapshots(session)
        reader = client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=3, timeout=1)
        with pytest.raises(RuntimeError, match="explicit iterator context"):
            next(reader)
        assert not session.sockets
        with reader:
            assert next(reader)["request_key"] == "original"
        assert wire.closed and wire.receive_count == 1 and not session.closed
        other = snapshots(session)
        reader = client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=3, timeout=1)
        reader.__enter__()
        next(reader)
        client.close()
        assert other.closed
    assert session.closed


def test_sync_callback_may_make_sequential_calls_and_completion_wins_late_resume(sessions):
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = scripted(sessions[0])
        wire = snapshots(session, 1)
        session.replies.append(Reply(request_receipt("acct", "ordinary_order", "original")))
        prepared = prepare_operation(READ, path_parameters={**{"account_id": "acct", "request_key": "original"}, "task": "ordinary_order"})
        def callback(snapshot):
            with pytest.raises(RuntimeError):
                asyncio.get_running_loop()
            assert not client._busy
            assert client.execute(prepared) == receipt_for(prepared)
        assert client.consume_request_snapshots("acct", "ordinary_order", "original", callback, max_snapshots=1, timeout=1) == 1
        assert wire.closed and wire.receive_count == 1
        wire = snapshots(session, 1)
        with client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=1, timeout=.02) as reader:
            next(reader)
            time.sleep(.03)
            with pytest.raises(StopIteration):
                next(reader)
        assert wire.closed


def test_sync_callback_overrun_is_cooperative_and_coroutine_is_closed(sessions):
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = sessions[0]
        wire = snapshots(session)
        with pytest.raises(CalderPollingTimeout):
            client.consume_request_snapshots("acct", "ordinary_order", "original", lambda snapshot: time.sleep(.03), max_snapshots=3, timeout=.01)
        assert wire.closed and wire.receive_count == 1
        wire = snapshots(session)
        abandoned = []
        async def async_callback(snapshot):
            raise AssertionError("must not run")
        def accidental(snapshot):
            coroutine = async_callback(snapshot)
            abandoned.append(coroutine)
            return coroutine
        with pytest.raises(TypeError, match="must return None"):
            client.consume_request_snapshots("acct", "ordinary_order", "original", accidental, max_snapshots=3, timeout=1)
        assert abandoned[0].cr_frame is None and wire.closed


def test_iterator_parse_error_and_callback_error_close_without_wrapping(sessions):
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = sessions[0]
        wire = StreamConnection([text_frame("{}")])
        session.connections.append(wire)
        with pytest.raises(Exception):
            with client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=1, timeout=1) as reader:
                next(reader)
        assert wire.closed
        wire = snapshots(session)
        failure = LookupError("caller-owned")
        def callback(snapshot):
            raise failure
        with pytest.raises(LookupError) as caught:
            client.consume_request_snapshots("acct", "ordinary_order", "original", callback, max_snapshots=3, timeout=1)
        assert caught.value is failure and wire.closed and wire.receive_count == 1


@pytest.mark.parametrize("mode", ["iterator", "callback"])
@pytest.mark.parametrize("key", ["original", "misrouted-private-reference"])
@pytest.mark.parametrize("cleanup_failure", [False, True])
def test_sync_snapshot_correlation_before_delivery_and_primary_cleanup(sessions, mode, key, cleanup_failure):
    from calder_markets import CalderClientError, CalderStreamError
    class CleanupFailure(BaseException):
        pass
    class Wire(StreamConnection):
        async def close(self):
            await super().close()
            if cleanup_failure:
                raise CleanupFailure("cleanup-only")
    value = request_snapshot()
    value["request_key"] = key
    seen = []
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = sessions[0]
        wire = Wire([text_frame(json.dumps({"contract_version": 4, "kind": "snapshot", "request": value}))])
        session.connections.append(wire)
        def consume():
            if mode == "iterator":
                with client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=1, timeout=1) as reader:
                    seen.extend(reader)
            else:
                assert client.consume_request_snapshots("acct", "ordinary_order", "original", seen.append, max_snapshots=1, timeout=1) == 1
        if key != "original":
            with pytest.raises(CalderStreamError) as caught:
                consume()
            assert isinstance(caught.value, CalderClientError) and caught.value.status is None
            assert "misrouted" not in str(caught.value) + repr(vars(caught.value))
            assert not seen and caught.value.__context__ is None
        elif cleanup_failure:
            with pytest.raises(CleanupFailure):
                consume()
            assert seen == [value]
        else:
            consume()
            assert seen == [value]
        assert wire.closed and wire.close_count == wire.receive_count == 1
        assert not session.closed and not session.sent and len(session.sockets) == 1
        assert not client._adapters


def test_snapshot_deadline_expires_after_entry_before_first_demand(sessions, monkeypatch):
    from types import SimpleNamespace
    from calder_markets import polling
    now = [0.0]
    monkeypatch.setattr(polling, "time", SimpleNamespace(monotonic=lambda: now[0]))
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = sessions[0]
        wire = snapshots(session)
        reader = client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=3, timeout=5)
        with reader:
            assert not session.sockets and not session.sent
            now[0] = 6.0
            with pytest.raises(CalderPollingTimeout):
                next(reader)
        assert not session.sockets and not session.sent
        assert list(session.connections) == [wire]
        assert wire.receive_count == wire.close_count == 0 and not wire.closed
        assert not client._adapters and not session.closed
    assert session.closed


def test_snapshot_construction_delay_does_not_consume_entry_deadline(sessions, monkeypatch):
    from types import SimpleNamespace
    from calder_markets import polling
    now = [0.0]
    monkeypatch.setattr(polling, "time", SimpleNamespace(monotonic=lambda: now[0]))
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = sessions[0]
        wire = snapshots(session)
        reader = client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=3, timeout=5)
        now[0] = 100.0
        with reader:
            assert not session.sockets and not session.sent
            now[0] = 104.0
            assert next(reader)["request_key"] == "original"
            assert len(session.sockets) == wire.receive_count == 1
            now[0] = 106.0
            with pytest.raises(CalderPollingTimeout):
                next(reader)
        assert wire.closed and wire.close_count == wire.receive_count == 1
        assert not session.sent and not session.closed and not client._adapters


def test_snapshot_context_without_demand_preserves_body_error_and_opens_nothing(sessions):
    failure = LookupError("caller-body")
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = sessions[0]
        with pytest.raises(LookupError) as caught:
            with client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=1, timeout=5):
                assert not session.sockets
                raise failure
        assert caught.value is failure
        assert not session.sockets and not session.sent and not client._adapters
        assert not session.closed


def test_snapshot_cancelled_open_preserves_cancellation_and_releases_adapter(sessions):
    failure = asyncio.CancelledError("caller-cancelled")
    with CalderSyncClient("https://scoped.invalid", "synthetic") as client:
        session = sessions[0]
        session.connections.append(failure)
        with pytest.raises(asyncio.CancelledError) as caught:
            with client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=1, timeout=5) as reader:
                assert not session.sockets
                next(reader)
        assert caught.value is failure and len(session.sockets) == 1
        assert not session.sent and not client._adapters and not session.closed


@pytest.mark.parametrize("owner", ["client", "iterator"])
@pytest.mark.parametrize("body_type,cleanup_type", [
    (LookupError, RuntimeError),
    (LookupError, asyncio.CancelledError),
    (LookupError, KeyboardInterrupt),
    (LookupError, SystemExit),
    (asyncio.CancelledError, RuntimeError),
    (KeyboardInterrupt, RuntimeError),
    (SystemExit, RuntimeError),
    (asyncio.CancelledError, KeyboardInterrupt),
    (None, RuntimeError),
    (None, asyncio.CancelledError),
    (None, KeyboardInterrupt),
    (None, SystemExit),
])
def test_production_context_cleanup_precedence(sessions, monkeypatch, owner, body_type, cleanup_type):
    from calder_markets import CalderStreamError, CalderTransportError
    client = CalderSyncClient("https://scoped.invalid", "synthetic")
    session = sessions[0]
    loop = client._runner.get_loop()
    cleanup = cleanup_type("fresh-cleanup")
    body = body_type("body-primary") if body_type is not None else None
    runner_closes = []
    runner_close = client._runner.close
    def close_runner():
        runner_closes.append(True)
        runner_close()
    monkeypatch.setattr(client._runner, "close", close_runner)
    class Wire(StreamConnection):
        async def close(self):
            await super().close()
            if owner == "iterator":
                raise cleanup
    wire = Wire([text_frame(json.dumps({"contract_version": 4, "kind": "snapshot", "request": request_snapshot()}))])
    session.connections.append(wire)
    if owner == "client":
        session_close = session.close
        async def close_session():
            await session_close()
            raise cleanup
        monkeypatch.setattr(session, "close", close_session)
    interruptions = (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
    expected = (body if isinstance(body, interruptions) else cleanup
                if isinstance(cleanup, interruptions) or body is None else body)
    expected_type = type(expected)
    if expected is cleanup and cleanup_type is RuntimeError:
        expected_type = CalderTransportError if owner == "client" else CalderStreamError
    try:
        with pytest.raises(expected_type) as caught:
            if owner == "client":
                with client:
                    reader = client.group_request_snapshots((("acct", "ordinary_order", "original"),), max_snapshots=2, timeout=1, failure_policy="isolate")
                    reader.__enter__()
                    next(reader)
                    if body is not None:
                        raise body
            else:
                with client.group_request_snapshots((("acct", "ordinary_order", "original"),), max_snapshots=2, timeout=1, failure_policy="isolate") as reader:
                    next(reader)
                    if body is not None:
                        raise body
        if expected_type is type(expected):
            assert caught.value is expected
        assert wire.closed and wire.close_count == wire.receive_count == 1
        assert reader._closed and not client._adapters
    finally:
        client.close()
    client.close()
    assert session.closed and session.close_count == 1
    assert loop.is_closed() and runner_closes == [True]
    assert not session.sent and len(session.sockets) == 1


@pytest.mark.parametrize("interrupt_stage", ["session", "runner"])
def test_production_close_does_not_lose_later_fresh_interruption(sessions, monkeypatch, interrupt_stage):
    client = CalderSyncClient("https://scoped.invalid", "synthetic")
    session = sessions[0]
    loop = client._runner.get_loop()
    interruption = asyncio.CancelledError("later-cleanup")
    class Wire(StreamConnection):
        async def close(self):
            await super().close()
            raise RuntimeError("earlier-adapter")
    wires = [Wire([text_frame(json.dumps({"contract_version": 4, "kind": "snapshot", "request": request_snapshot()}))]) for _ in range(2)]
    readers = []
    for wire in wires:
        session.connections.append(wire)
        reader = client.group_request_snapshots((("acct", "ordinary_order", "original"),), max_snapshots=2, timeout=1, failure_policy="isolate")
        reader.__enter__()
        next(reader)
        readers.append(reader)
    session_close = session.close
    async def close_session():
        await session_close()
        if interrupt_stage == "session":
            raise interruption
        raise RuntimeError("ordinary-session")
    monkeypatch.setattr(session, "close", close_session)
    runner_close = client._runner.close
    runner_closes = []
    def close_runner():
        runner_closes.append(True)
        runner_close()
        if interrupt_stage == "runner":
            raise interruption
        raise RuntimeError("ordinary-runner")
    monkeypatch.setattr(client._runner, "close", close_runner)
    with pytest.raises(asyncio.CancelledError) as caught:
        with client:
            raise LookupError("ordinary-body")
    assert caught.value is interruption
    client.close()
    assert not client._adapters and all(reader._closed for reader in readers)
    assert all(wire.closed and wire.close_count == wire.receive_count == 1 for wire in wires)
    assert session.closed and session.close_count == 1
    assert loop.is_closed() and runner_closes == [True]
    assert not session.sent and len(session.sockets) == 2


def test_production_body_cancellation_survives_runner_failure(sessions, monkeypatch):
    client = CalderSyncClient("https://scoped.invalid", "synthetic")
    loop = client._runner.get_loop()
    runner_close = client._runner.close
    closes = []
    def close_runner():
        closes.append(True)
        runner_close()
        raise RuntimeError("runner-cleanup")
    monkeypatch.setattr(client._runner, "close", close_runner)
    primary = asyncio.CancelledError("caller-owned")
    with pytest.raises(asyncio.CancelledError) as caught:
        with client:
            raise primary
    assert caught.value is primary
    client.close()
    assert loop.is_closed() and closes == [True]
    assert sessions[0].closed and sessions[0].close_count == 1
    assert not sessions[0].sent and not sessions[0].sockets and not client._adapters


@pytest.mark.parametrize("primary_type", [LookupError, asyncio.CancelledError, KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("cleanup_type", [RuntimeError, asyncio.CancelledError, KeyboardInterrupt, SystemExit])
def test_failed_pull_uses_context_cleanup_precedence(sessions, monkeypatch, primary_type, cleanup_type):
    client = CalderSyncClient("https://scoped.invalid", "synthetic")
    session = sessions[0]
    loop = client._runner.get_loop()
    wire = snapshots(session)
    primary = primary_type("pull-primary")
    cleanup = cleanup_type("fresh-cleanup")
    interruptions = (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
    expected = (cleanup if isinstance(cleanup, interruptions)
                and not isinstance(primary, interruptions) else primary)
    calls = []
    runner_closes = []
    run = client._run
    runner_close = client._runner.close
    def close_runner():
        runner_closes.append(True)
        runner_close()
    monkeypatch.setattr(client._runner, "close", close_runner)
    # Inject at the Runner boundary: controls must not escape a child Task.
    # Cleanup still executes the real generator/stream close before injection.
    def failed_run(create):
        if not calls:
            calls.append("pull")
            raise primary
        calls.append("close")
        run(create)
        calls.append("closed")
        raise cleanup
    reader = client.request_snapshots("acct", "ordinary_order", "original", max_snapshots=3, timeout=1)
    try:
        with reader:
            assert next(reader)["request_key"] == "original"
            with monkeypatch.context() as seam:
                seam.setattr(client, "_run", failed_run)
                with pytest.raises(type(expected)) as caught:
                    next(reader)
                assert caught.value is expected
                assert calls == ["pull", "close", "closed"]
                assert reader._closed and not client._adapters
                assert wire.closed and wire.close_count == wire.receive_count == 1
                reader.close()
                with pytest.raises(StopIteration):
                    next(reader)
                assert calls == ["pull", "close", "closed"]
            assert not session.closed and not session.sent and len(session.sockets) == 1
    finally:
        client.close()
    client.close()
    assert loop.is_closed() and runner_closes == [True]
    assert session.closed and session.close_count == 1
    assert wire.close_count == wire.receive_count == 1 and not client._adapters
