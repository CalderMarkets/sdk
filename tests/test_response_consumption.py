"""Independent synthetic retained projections and connected read consumption."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import asyncio
from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from calder_markets import (CalderParseError, CalderPollingTimeout, CalderStreamError, iter_request_snapshots, observe_read, parse_request_snapshot)
from calder_markets import polling
from conftest import Reply, StreamConnection, text_frame




def request_snapshot(controller=False):
    from examples.typed_configuration import request_receipt
    return request_receipt("acct", "market_making" if controller else "ordinary_order", "original")


def snapshot_frame(controller=False):
    return {"contract_version": 4, "kind": "snapshot", "request": request_snapshot(controller)}


@pytest.mark.parametrize("controller", [False, True])
def test_snapshot_variants_do_not_require_each_other(controller):
    raw = request_snapshot(controller)
    result = parse_request_snapshot(raw)
    assert result == raw and result is not raw
    assert result["task"] == ("market_making" if controller else "ordinary_order")
    assert result["references"]["venue_order_id"] is None
    raw["unknown"] = None
    with pytest.raises(CalderParseError):
        parse_request_snapshot(raw)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), object(), {1: "bad"}])
def test_unknown_values_must_still_be_finite_json_without_echoing_keys(value):
    raw = request_snapshot()
    raw["secret-name-and-token"] = {"url-with-credential": value}
    with pytest.raises(CalderParseError) as caught:
        parse_request_snapshot(raw)
    assert "secret-name" not in str(caught.value) + repr(caught.value.__dict__)
    assert "url-with" not in str(caught.value)


def test_cyclic_unknown_input_and_deep_input_fail_with_safe_categories():
    raw = request_snapshot()
    raw["private"] = raw
    with pytest.raises(CalderParseError) as caught:
        parse_request_snapshot(raw)
    assert caught.value.category == "contract"
    deep = request_snapshot()
    value = []
    for _ in range(2000):
        value = [value]
    deep["private"] = value
    with pytest.raises(CalderParseError) as caught:
        parse_request_snapshot(deep)
    assert caught.value.category == "contract" and caught.value.__context__ is None


class SnapshotReader:
    def __init__(self, values):
        self.values = iter(values)
        self.calls = 0
        self.closed = False

    async def receive(self):
        self.calls += 1
        return next(self.values)


@pytest.fixture
def fake_clock(monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(polling, "time", SimpleNamespace(monotonic=lambda: clock.now))
    return clock


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [1, 2])
async def test_late_snapshot_resume_sample_bound_precedes_deadline(fake_clock, bound):
    reader = SnapshotReader([snapshot_frame(), snapshot_frame(True)])
    snapshots = iter_request_snapshots(reader, max_snapshots=bound, timeout=1)
    await anext(snapshots)
    fake_clock.now = 2
    with pytest.raises(StopAsyncIteration if bound == 1 else CalderPollingTimeout):
        await anext(snapshots)
    assert reader.calls == 1 and not reader.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("count,timeout", [(True, 1), (0, 1), (1, False), (1, float("inf"))])
async def test_snapshot_bounds_rejected_before_receive(count, timeout):
    reader = SnapshotReader([])
    with pytest.raises(ValueError):
        await anext(iter_request_snapshots(reader, max_snapshots=count, timeout=timeout))
    assert reader.calls == 0


@pytest.mark.asyncio
async def test_independent_reader_timeout_is_not_adapter_deadline():
    error = TimeoutError("owned-by-reader")
    class Reader:
        async def receive(self):
            raise error
    iterator = iter_request_snapshots(Reader(), max_snapshots=1, timeout=1)
    with pytest.raises(TimeoutError) as caught:
        await anext(iterator)
    assert caught.value is error and not isinstance(caught.value, CalderPollingTimeout)


@pytest.mark.parametrize("mutation", ["version", "task", "missing_intent", "nullable_worker", "partial_without_issue", "extra"])
def test_closed_v4_receipt_conditions(mutation):
    raw = request_snapshot()
    if mutation == "version": raw["contract_version"] = 3
    elif mutation == "task": raw["task"] = "grid"
    elif mutation == "missing_intent": raw.pop("intent")
    elif mutation == "nullable_worker": raw["worker"] = None
    elif mutation == "partial_without_issue": raw["intent"] = {"availability": "partial", "terms": {}}
    else: raw["unknown"] = "private-body-value"
    with pytest.raises(CalderParseError) as caught:
        parse_request_snapshot(raw)
    assert "private-body-value" not in repr(vars(caught.value)) + str(caught.value)
