"""Controlled-clock observation, errors, deadlines and caller cancellation."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import asyncio
from collections import deque
from types import SimpleNamespace

import pytest

from calder_markets import wait_for_request, CalderPollingTimeout, CalderRateLimitError
from calder_markets import polling
from conftest import Reply


class Clock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    async def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(polling, "time", SimpleNamespace(monotonic=clock.monotonic))
    # Replace only this module's asyncio facade, never the event loop clock.
    monkeypatch.setattr(polling, "asyncio", SimpleNamespace(
        sleep=clock.sleep, wait_for=asyncio.wait_for, TimeoutError=asyncio.TimeoutError,
    ))
    return clock


def select_status(value):
    return value.get("worker", {}).get("state")


@pytest.mark.asyncio
async def test_explicit_wait_only_repeats_successful_reads(client, sessions, clock):
    final = request_receipt("acct", "ordinary_order", "original", quantity="0.01000", worker="completed")
    async with client:
        session = sessions[0]
        session.replies.extend([Reply(request_receipt("acct", "ordinary_order", "original", worker="created")), Reply(request_receipt("acct", "ordinary_order", "original", worker="active")), Reply(final)])
        result = await wait_for_request(client, "acct", "ordinary_order", "original", terminal_states={"completed"}, status=select_status, timeout=10, interval=2)
        assert result == final and result is not final
        assert clock.sleeps == [2, 2]
        assert [(s.method, s.url, s.body) for s in session.sent] == [
            ("GET", "https://scoped.invalid/v4/accounts/acct/requests/ordinary_order/original", None)
        ] * 3


@pytest.mark.asyncio
async def test_terminal_first_result_does_not_sleep(client, sessions, clock):
    async with client:
        sessions[0].replies.append(Reply(request_receipt("acct", "ordinary_order", "r", worker="completed")))
        result = await wait_for_request(client, "acct", "ordinary_order", "r", terminal_states={"completed"}, status=select_status, timeout=4)
        assert result == request_receipt("acct", "ordinary_order", "r", worker="completed")
        assert clock.sleeps == []
        assert len(sessions[0].sent) == 1


@pytest.mark.asyncio
async def test_deadline_bounds_last_sleep_and_does_not_read_again(client, sessions, clock):
    async with client:
        sessions[0].replies.extend([Reply(), Reply(), Reply({"unexpected": True})])
        with pytest.raises(CalderPollingTimeout):
            await wait_for_request(client, "acct", "ordinary_order", "r", terminal_states={"completed"}, status=select_status, timeout=3, interval=2)
        assert clock.sleeps == [2, 1]
        assert len(sessions[0].sent) == 2
        assert len(sessions[0].replies) == 1


@pytest.mark.asyncio
async def test_rate_limit_does_not_trigger_next_poll(client, sessions, clock):
    async with client:
        sessions[0].replies.extend([Reply(status=429), Reply(request_receipt("acct", "ordinary_order", "r", worker="completed"))])
        with pytest.raises(CalderRateLimitError):
            await wait_for_request(client, "acct", "ordinary_order", "r", terminal_states={"completed"}, status=select_status, timeout=4)
        assert len(sessions[0].sent) == 1
        assert clock.sleeps == []


@pytest.mark.asyncio
async def test_cancellation_in_read_propagates_without_stop(client, sessions, clock):
    async with client:
        sessions[0].replies.append(asyncio.CancelledError())
        with pytest.raises(asyncio.CancelledError):
            await wait_for_request(client, "acct", "ordinary_order", "r", terminal_states={"completed"}, status=select_status, timeout=4)
        assert [s.method for s in sessions[0].sent] == ["GET"]
        assert clock.sleeps == []


@pytest.mark.asyncio
async def test_selector_error_stops_without_followup(client, sessions, clock):
    def selector(_value):
        raise LookupError("unrecognized serving shape")
    async with client:
        sessions[0].replies.append(Reply())
        with pytest.raises(LookupError):
            await wait_for_request(client, "acct", "ordinary_order", "r", terminal_states={"completed"}, status=selector, timeout=4)
        assert len(sessions[0].sent) == 1
        assert clock.sleeps == []


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("timeout", 0), ("timeout", -1), ("timeout", float("inf")), ("timeout", float("nan")),
    ("timeout", True), ("interval", 0), ("interval", -1), ("interval", False),
    ("interval", float("nan")), ("interval", float("inf")),
])
async def test_invalid_bounds_fail_before_first_read(client, sessions, field, value):
    kwargs = {"timeout": 5, "interval": 1, field: value}
    async with client:
        with pytest.raises(ValueError):
            await wait_for_request(client, "acct", "ordinary_order", "r", terminal_states={"completed"}, status=select_status, **kwargs)
        assert sessions[0].sent == []


@pytest.mark.asyncio
@pytest.mark.parametrize("labels", [set(), {""}, "done", {1}])
async def test_terminal_labels_must_be_explicit_nonempty_collection(client, sessions, labels):
    async with client:
        with pytest.raises(ValueError):
            await wait_for_request(client, "acct", "ordinary_order", "r", terminal_states=labels, status=select_status, timeout=5)
        assert sessions[0].sent == []


@pytest.mark.asyncio
async def test_outer_deadline_cancels_slow_read():
    started = asyncio.Event()
    stopped = asyncio.Event()
    class SlowReader:
        async def read(self, account_id, task, request_key):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()
    with pytest.raises(CalderPollingTimeout):
        await wait_for_request(SlowReader(), "acct", "ordinary_order", "r", terminal_states={"completed"}, status=select_status, timeout=0.01)
    assert started.is_set()
    assert stopped.is_set()


@pytest.mark.asyncio
async def test_cancellation_during_interval_never_creates_background_read(client, sessions, monkeypatch):
    sleep_entered = asyncio.Event()
    sleep_cancelled = asyncio.Event()
    async def cancellable_sleep(_seconds):
        sleep_entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            sleep_cancelled.set()
    monkeypatch.setattr(polling, "asyncio", SimpleNamespace(
        sleep=cancellable_sleep, wait_for=asyncio.wait_for, TimeoutError=asyncio.TimeoutError,
    ))
    async with client:
        sessions[0].replies.extend([Reply(request_receipt("acct", "ordinary_order", "r", worker="active")), Reply(request_receipt("acct", "ordinary_order", "r", worker="completed"))])
        task = asyncio.create_task(wait_for_request(client, "acct", "ordinary_order", "r", terminal_states={"completed"}, status=select_status, timeout=10))
        await asyncio.wait_for(sleep_entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert sleep_cancelled.is_set()
        assert len(sessions[0].sent) == 1
        assert sessions[0].sent[0].method == "GET"
        assert len(sessions[0].replies) == 1


@pytest.mark.asyncio
async def test_terminal_label_collection_is_snapshotted(client, sessions, clock):
    labels = {"completed"}
    def selector(value):
        labels.clear()
        return value.get("worker", {}).get("state")
    async with client:
        sessions[0].replies.append(Reply(request_receipt("acct", "ordinary_order", "r", worker="completed")))
        result = await wait_for_request(client, "acct", "ordinary_order", "r", terminal_states=labels, status=selector, timeout=4)
        assert result == request_receipt("acct", "ordinary_order", "r", worker="completed")
        assert labels == set()
        assert clock.sleeps == []
        assert len(sessions[0].sent) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["reader", "predicate"])
async def test_observe_preserves_independent_timeout_identity(where):
    from calder_markets import observe_read
    error = TimeoutError("independent-owner")
    calls = []
    async def read():
        calls.append("read")
        if where == "reader":
            raise error
        return {"retained": True}
    def done(value):
        calls.append("predicate")
        raise error
    with pytest.raises(TimeoutError) as caught:
        await observe_read(read, done=done, timeout=1)
    assert caught.value is error and not isinstance(caught.value, CalderPollingTimeout)
    assert calls == (["read"] if where == "reader" else ["read", "predicate"])


@pytest.mark.asyncio
async def test_observe_returns_same_typed_value_and_accounts_for_callback_time(clock):
    from calder_markets import observe_read
    values = [{"status": "running"}, {"status": "selected"}]
    index = iter(values)
    async def read():
        return next(index)
    assert await observe_read(read, done=lambda result: result["status"] == "selected", timeout=5, interval=2) is values[1]
    assert clock.sleeps == [2]
    def slow_done(value):
        clock.now += 10
        return True
    async def final():
        return values[1]
    with pytest.raises(CalderPollingTimeout):
        await observe_read(final, done=slow_done, timeout=1)


@pytest.mark.asyncio
async def test_wait_independent_protocol_timeout_baseline_reproduction_then_fix():
    import hashlib
    import importlib.util
    import os
    from pathlib import Path
    baseline = os.environ.get("CALDER_BASELINE_POLLING")
    error = TimeoutError("reader-owned")
    class Reader:
        calls = 0
        async def read(self, account_id, task, request_key):
            self.calls += 1
            raise error
    if baseline:
        path = Path(baseline)
        assert hashlib.sha256(path.read_bytes()).hexdigest() == 'cba7beb486fff00d6d99a91c6e72ea4e5b18ec0b54dfcdce4b73d59e1cffad3c'
        spec = importlib.util.spec_from_file_location("calder_markets._baseline_polling", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with pytest.raises(CalderPollingTimeout) as caught:
            await module.wait_for_request(Reader(), "acct", "ordinary_order", "key", terminal_states={"completed"}, status=lambda x: None, timeout=1)
        assert caught.value is not error
        print("Baseline protocol timeout behavior reproduced")
    reader = Reader()
    with pytest.raises(TimeoutError) as caught:
        await wait_for_request(reader, "acct", "ordinary_order", "key", terminal_states={"completed"}, status=lambda x: None, timeout=1)
    assert caught.value is error and reader.calls == 1


@pytest.mark.asyncio
async def test_observe_rejects_async_predicate_and_closes_coroutine(clock):
    from calder_markets import observe_read
    value = object()
    reads, coroutines, entered = [], [], []
    async def read():
        reads.append(value)
        return value
    async def async_done(result):
        entered.append(result)
        return True
    def done(result):
        assert result is value
        coroutine = async_done(result)
        coroutines.append(coroutine)
        return coroutine
    with pytest.raises(TypeError, match="Completion predicate must return bool"):
        await observe_read(read, done=done, timeout=5)
    assert reads == [value] and not entered and not clock.sleeps
    assert len(coroutines) == 1 and coroutines[0].cr_frame is None


@pytest.mark.asyncio
async def test_observe_rejects_noncoroutine_awaitable_without_taking_ownership(clock):
    from calder_markets import observe_read
    future = asyncio.get_running_loop().create_future()
    reads = []
    async def read():
        reads.append("original")
        return future
    try:
        with pytest.raises(TypeError, match="Completion predicate must return bool"):
            await observe_read(read, done=lambda result: result, timeout=5)
        assert reads == ["original"] and not clock.sleeps
        assert not future.done() and not future.cancelled()
    finally:
        future.cancel()


@pytest.mark.asyncio
@pytest.mark.parametrize("verdict", [0, 1, None, "selected"])
async def test_observe_requires_exact_bool_not_truthiness(verdict, clock):
    from calder_markets import observe_read
    value = object()
    reads = []
    async def read():
        reads.append(value)
        return value
    with pytest.raises(TypeError, match="Completion predicate must return bool"):
        await observe_read(read, done=lambda result: verdict, timeout=5)
    assert reads == [value] and not clock.sleeps
