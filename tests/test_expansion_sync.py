"""Sync adapters run the same installed async owners, not a second engine."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import asyncio
from contextlib import contextmanager
import inspect
import threading
import time
from unittest.mock import patch

import pytest

from calder_markets import CalderPollingTimeout, CalderSyncClient
from calder_markets.testing import CommonStreamScript, HttpStep, StreamFrame, scripted_client
from examples.collect_originals import original_reads
from examples.group_common_streams import frame as example_frame

def frame(key):
    return example_frame(key, account="acct")


@contextmanager
def sync_fixture(fixture):
    # Test-local constructor seam only. Production constructor stays unchanged;
    # the real subclass overrides solely its private session factory.
    with patch("calder_markets.sync.CalderClient", return_value=fixture._client):
        client = CalderSyncClient("https://offline.invalid", "synthetic")
    try:
        yield client
    finally:
        client.close()
        fixture.assert_complete()
        assert fixture.closed


def test_sync_finite_uses_same_owner_and_order():
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a, observations={"cycle_number": 1})), HttpStep(b, receipt_for(b, observations={"cycle_number": 2}))))
    with sync_fixture(fixture) as client:
        values = client.collect_reads((a, b), concurrency=1, timeout=1)
        assert [v.value.data["observations"]["cycle_number"] for v in values] == [1, 2]
        assert not client._busy
        with pytest.raises(RuntimeError):
            asyncio.get_running_loop()


def test_sync_done_runs_inside_busy_loop_reentry_rejected_and_terminal_delivered():
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a)),))
    with sync_fixture(fixture) as client:
        seen = []
        def done(index, result):
            seen.append((index, client._busy, asyncio.get_running_loop()))
            with pytest.raises(RuntimeError):
                client.execute(a)
            return True
        with client.monitor_reads((a,), done=done, interval=1, concurrency=1,
                                  timeout=1, max_samples=2) as samples:
            sample = next(samples)
            assert sample.number == 1 and sample.outcome.index == 0
            assert not client._busy
            with pytest.raises(RuntimeError):
                asyncio.get_running_loop()
            with pytest.raises(StopIteration):
                next(samples)
        assert seen[0][0:2] == (0, True)
        assert not client._adapters


@pytest.mark.parametrize("kind", ["awaitable", "non_bool", "failure"])
def test_sync_predicate_rejection_closes_owned_work_and_coroutines(kind):
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a)), HttpStep(b, receipt_for(b))))
    returned = []
    primary = RuntimeError("predicate")
    async def accidental():
        return True
    def done(*args):
        if kind == "awaitable":
            value = accidental()
            returned.append(value)
            return value
        if kind == "non_bool":
            return 1
        raise primary
    with sync_fixture(fixture) as client:
        with client.monitor_reads((a, b), done=done, interval=1, concurrency=2,
                                  timeout=1, max_samples=3) as samples:
            with pytest.raises(RuntimeError if kind == "failure" else TypeError) as caught:
                next(samples)
            if kind == "failure":
                assert caught.value is primary
        assert all(item.closed for item in fixture._session._responses)
        assert all(inspect.getcoroutinestate(c) == inspect.CORO_CLOSED for c in returned)


def test_sync_group_break_closes_both_and_paused_deadline_is_absolute():
    fixture = scripted_client(common_streams=(
        CommonStreamScript("acct", "ordinary_order", "a", (StreamFrame("text", frame("a")),)),
        CommonStreamScript("acct", "ordinary_order", "b", (StreamFrame("text", frame("b")),)),
    ))
    with sync_fixture(fixture) as client:
        with client.group_request_snapshots((("acct", "ordinary_order", "a"), ("acct", "ordinary_order", "b")), timeout=0.02,
                                             max_snapshots=3, failure_policy="isolate") as events:
            assert next(events).index == 0
            time.sleep(0.04)
            with pytest.raises(CalderPollingTimeout):
                next(events)
        assert all(c.closed for c in fixture._session._connections)
        assert len(fixture._session._connections) == 2


def test_sync_group_explicit_break_and_wrong_thread_rejection():
    fixture = scripted_client(common_streams=(
        CommonStreamScript("acct", "ordinary_order", "a", (StreamFrame("text", frame("a")),)),
        CommonStreamScript("acct", "ordinary_order", "b", (StreamFrame("text", frame("b")),)),
    ))
    with sync_fixture(fixture) as client:
        with client.group_request_snapshots((("acct", "ordinary_order", "a"), ("acct", "ordinary_order", "b")), timeout=1,
                                             max_snapshots=3, failure_policy="isolate") as events:
            for _ in events:
                break
        assert all(c.closed for c in fixture._session._connections)
        failures = []
        def wrong():
            try:
                client.collect_reads((), concurrency=1, timeout=1)
            except RuntimeError as error:
                failures.append(str(error))
        thread = threading.Thread(target=wrong)
        thread.start()
        thread.join()
        assert failures == ["Sync client belongs to its creating thread"]


@pytest.mark.asyncio
async def test_sync_creation_rejected_in_running_loop():
    with pytest.raises(RuntimeError, match="running event loop"):
        CalderSyncClient("https://offline.invalid", "synthetic")


def test_sync_context_entry_counts_time_before_first_demand_without_send():
    a, _, _ = original_reads()
    fixture = scripted_client()
    with sync_fixture(fixture) as client:
        with client.monitor_reads((a,), done=lambda *_: True, interval=1, concurrency=1,
                                  timeout=0.01, max_samples=1) as samples:
            time.sleep(0.03)
            with pytest.raises(CalderPollingTimeout):
                next(samples)
        assert fixture.calls == ()


def test_selected_value_adapter_retains_existing_internal_sync_seam():
    # Constructor-seam check; installed public-factory checks run separately.
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}})),))
    with sync_fixture(fixture) as client:
        with client.observe_read_values((a,), pointers=("/observations/accounting/pnl_quote",), done=lambda *_: True,
                                        interval=1, concurrency=1, timeout=1, max_samples=1,
                                        max_value_bytes=32, max_total_bytes=64) as events:
            assert next(events).changes[0].after.value == 1
        assert not client._adapters
