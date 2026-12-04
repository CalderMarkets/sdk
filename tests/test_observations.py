"""Local difference fidelity, bounded pull/serial processing and cleanup."""
import asyncio
import json
from copy import deepcopy

import pytest

from calder_markets import (
    CalderPollingTimeout, CalderStreamError, ObservationBudget, ObservationLimit,
    consume_request_changes, iter_request_changes,
)
from conftest import StreamConnection, text_frame
from test_response_consumption import request_snapshot


class Reader:
    def __init__(self, values):
        self.values = iter(values)
        self.calls = 0

    async def receive(self):
        self.calls += 1
        return {"contract_version": 4, "kind": "snapshot", "request": next(self.values)}


@pytest.mark.asyncio
async def test_missing_null_unknown_status_and_unchanged_sample_indices():
    first = request_snapshot()
    second = {**first, "worker": {"availability": "unavailable_state", "reason": "unrecognized_state"},
              "observations": {"accounting": {"pnl_quote": None}}}
    last = {**second, "observations": {"orders": [{"client_id": "child", "quantity": "0.0100", "venue_id": None}]}}
    reader = Reader([first, second, deepcopy(second), last])
    values = [item async for item in iter_request_changes(reader, request_key="original", paths=[("worker",), ("observations",)], max_snapshots=4, timeout=1, account_id="acct", task="ordinary_order")]
    assert [v.sample_index for v in values] == [1, 2, 4]
    assert values[0].initial and not values[1].initial
    changes = {item.path: item for item in values[1].changes}
    assert changes[("worker",)].after.value["availability"] == "unavailable_state"
    assert not changes[("observations",)].before.present
    assert changes[("observations",)].after.value["accounting"]["pnl_quote"] is None
    value = values[2].changes[0].after.value
    value["orders"].clear()
    last["observations"].clear()
    assert values[2].changes[0].after.value["orders"][0]["quantity"] == "0.0100"
    assert "0.0100" not in repr(values[2]) and reader.calls == 4


@pytest.mark.asyncio
async def test_key_order_is_not_change_and_boolean_is_not_integer():
    from calder_markets.observations import _Changes
    tracker = _Changes("acct", "ordinary_order", "original", [("observations",)], ObservationBudget())
    # Unit-level projection supports exact JSON type comparison; connected frames
    # must still pass the closed receipt parser before reaching this projection.
    base = request_snapshot()
    first = {**base, "observations": {"one": True, "two": None}}
    reordered = {**base, "observations": {"two": None, "one": True}}
    changed = {**base, "observations": {"two": None, "one": 1}}
    assert tracker.project(first) == tracker.project(reordered)
    assert tracker.project(first) != tracker.project(changed)


@pytest.mark.parametrize("paths", [[], [("private-property",)], [("worker",), ("worker",)], [("outcome", "private")]])
@pytest.mark.asyncio
async def test_invalid_paths_no_receive_and_errors_do_not_dump_input(paths):
    reader = Reader([])
    with pytest.raises(ValueError) as caught:
        await anext(iter_request_changes(reader, request_key="original", paths=paths, max_snapshots=1, timeout=1, account_id="acct", task="ordinary_order"))
    assert not reader.calls and "private" not in str(caught.value)


@pytest.mark.parametrize("budget,paths,extension", [
    (ObservationBudget(max_bytes=30), [("observations",)], {"orders": [{"client_id": "secret" * 100}]}),
    (ObservationBudget(max_depth=1), [("observations",)], {"children": [{"references": {"client_order_id": "child"}}]}),
    (ObservationBudget(max_nodes=2), [("observations",)], {"orders": [{"client_id": "one"}, {"client_id": "two"}]}),
    (ObservationBudget(max_changes=1), [("worker",), ("observations",)], {}),
])
@pytest.mark.asyncio
async def test_projection_and_change_bounds_never_emit_partial_sample(budget, paths, extension):
    reader = Reader([{**request_snapshot(), "observations": extension}])
    with pytest.raises(ObservationLimit) as caught:
        await anext(iter_request_changes(reader, request_key="original", paths=paths, max_snapshots=1, timeout=1, budget=budget, account_id="acct", task="ordinary_order"))
    assert reader.calls == 1 and "secret" not in str(caught.value)


@pytest.mark.asyncio
async def test_pull_backpressure_late_resume_and_terminal_budget_precedence(monkeypatch):
    from types import SimpleNamespace
    from calder_markets import polling
    now = 0.0
    monkeypatch.setattr(polling, "time", SimpleNamespace(monotonic=lambda: now))
    reader = Reader([request_snapshot(), request_snapshot()])
    iterator = iter_request_changes(reader, request_key="original", paths=[("worker",)], max_snapshots=2, timeout=1, account_id="acct", task="ordinary_order")
    await anext(iterator)
    now += 2
    await asyncio.sleep(0)
    assert reader.calls == 1
    with pytest.raises(CalderPollingTimeout):
        await anext(iterator)
    assert reader.calls == 1
    done = iter_request_changes(reader, request_key="original", paths=[("worker",)], max_snapshots=1, timeout=1, account_id="acct", task="ordinary_order")
    await anext(done)
    now += 2
    await asyncio.sleep(0)
    with pytest.raises(StopAsyncIteration):
        await anext(done)
    assert reader.calls == 2


@pytest.mark.asyncio
async def test_serial_changes_skip_repeats_backpressure_and_close_once(client, sessions):
    first = request_snapshot()
    second = {**first, "worker": {"availability": "reported", "state": "completed"}}
    wire = StreamConnection([text_frame(json.dumps({"contract_version": 4, "kind": "snapshot", "request": v})) for v in [first, first, second]])
    async with client:
        sessions[0].connections.append(wire)
        seen = []
        async def callback(value):
            seen.append((value.sample_index, wire.receive_count))
            await asyncio.sleep(0)
            assert wire.receive_count == seen[-1][1]
        count = await consume_request_changes(client, "acct", "ordinary_order", "original", callback,
                    paths=[("worker",)], max_snapshots=3, timeout=1)
        assert count == 2 and seen == [(1, 1), (3, 3)]
        assert wire.closed and wire.close_count == 1 and not sessions[0].closed
        assert not sessions[0].sent and len(sessions[0].sockets) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_kind", ["wrong_key", "callback", "cancel", "deadline", "budget"])
async def test_owned_failures_close_and_preserve_primary(client, sessions, failure_kind):
    first = request_snapshot()
    if failure_kind == "wrong_key":
        first["request_key"] = "private-misroute"
    class CloseFailure(StreamConnection):
        async def close(self):
            await super().close()
            raise ValueError("cleanup-only")
    wire = CloseFailure([text_frame(json.dumps({"contract_version": 4, "kind": "snapshot", "request": first}))])
    entered = asyncio.Event()
    original = RuntimeError("callback-primary")
    async def callback(change):
        entered.set()
        if failure_kind == "callback":
            raise original
        if failure_kind in ("cancel", "deadline"):
            await asyncio.Event().wait()
    async with client:
        sessions[0].connections.append(wire)
        budget = ObservationBudget(max_bytes=1) if failure_kind == "budget" else ObservationBudget()
        task = asyncio.create_task(consume_request_changes(client, "acct", "ordinary_order", "original", callback,
                    paths=[("worker",)], max_snapshots=1, timeout=.02, budget=budget))
        if failure_kind == "cancel":
            await entered.wait()
            task.cancel()
        expected = {"wrong_key": CalderStreamError, "callback": RuntimeError,
                    "cancel": asyncio.CancelledError, "deadline": CalderPollingTimeout, "budget": ObservationLimit}[failure_kind]
        with pytest.raises(expected) as caught:
            await task
        if failure_kind == "callback":
            assert caught.value is original
        assert wire.closed and wire.close_count == 1 and wire.receive_count == 1
        assert not sessions[0].sent and not sessions[0].closed


@pytest.mark.asyncio
async def test_invalid_serial_options_fail_before_acquisition(client, sessions):
    async def callback(change):
        raise AssertionError("no callback")
    async with client:
        for kwargs in ({"paths": []}, {"max_snapshots": 0}, {"timeout": 0}):
            options = {"paths": [("worker",)], "max_snapshots": 1, "timeout": 1, **kwargs}
            with pytest.raises(ValueError):
                await consume_request_changes(client, "acct", "ordinary_order", "original", callback, **options)
        assert not sessions[0].sockets and not sessions[0].sent
