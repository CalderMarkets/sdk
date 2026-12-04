"""Scalar addressing and native-monitor lifecycle scenarios; no server schema."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import asyncio
import inspect
import time
import pytest
from calder_markets import (ExecutionResult, RequestOptions, ReadValueSelectionError,
                            select_read_values, observe_read_values, CalderPollingTimeout)
from calder_markets.testing import HttpConversation, HttpStep, scripted_client, scripted_sync_client
from examples.collect_originals import original_reads


def select(data, pointers, **budgets):
    return select_read_values(ExecutionResult(data, 200, 0), pointers,
                              max_value_bytes=budgets.get("value", 128),
                              max_total_bytes=budgets.get("total", 256))


def test_scalar_escape_presence_exact_types_and_detachment():
    data = {"a/b": {"~x": "0.0100"}, "null": None, "false": False, "zero": 0, "float": 0.0,
            "list": ["first"], "01": "object-key", "~1": "once"}
    values = select(data, ("/a~1b/~0x", "/null", "/missing", "/false", "/zero", "/float",
                           "/list/0", "/01", "/~01"))
    assert [v.value for v in values] == ["0.0100", None, None, False, 0, 0.0, "first", "object-key", "once"]
    assert values[1].present and not values[2].present
    assert type(values[3].value) is bool and type(values[4].value) is int
    assert values[3] != values[4] != values[5]
    data["a/b"]["~x"] = "mutated"
    assert values[0].value == "0.0100"
    assert "0.0100" not in repr(values)


@pytest.mark.parametrize("pointers", [(), ("",), ("x",), ("/x", "/x"), ("/~",), ("/~2",),
                                       ("/" + "x" * 512,), ("/x" * 17,), tuple('/' + str(i) for i in range(17))])
def test_pointer_syntax_preflight_is_value_free(pointers):
    with pytest.raises(ValueError) as caught:
        select({}, pointers)
    assert "xxxxx" not in str(caught.value)


@pytest.mark.parametrize("pointers", ["/x", iter(("/x",)), (1,), (True,)])
def test_selector_types(pointers):
    with pytest.raises(TypeError):
        select({}, pointers)


@pytest.mark.parametrize("limit,kind", [(True, TypeError), (1.0, TypeError), (None, TypeError),
                                       (0, ValueError), (-1, ValueError)])
def test_budget_types(limit, kind):
    with pytest.raises(kind):
        select({}, ("/x",), value=limit)


@pytest.mark.parametrize("pointer", ["/a/01", "/a/-1", "/a/-", "/a/٠", "/a/0x"])
def test_array_index_full_ascii_and_no_append(pointer):
    with pytest.raises(ReadValueSelectionError):
        select({"a": [1]}, (pointer,))


def test_missing_huge_index_and_scalar_intermediate_no_custom_indexing():
    assert not select({"a": [1]}, ("/a/" + "9" * 500,))[0].present
    assert not select({"a": "text"}, ("/a/0",))[0].present
    class Unexpected:
        def __getitem__(self, key):
            raise AssertionError("Custom indexing must not execute")
    result = ExecutionResult({}, 200, 0)
    object.__setattr__(result, "data", {"a": Unexpected()})
    with pytest.raises(ReadValueSelectionError):
        select_read_values(result, ("/a/x",), max_value_bytes=100, max_total_bytes=100)


@pytest.mark.parametrize("data,pointers,limits", [({"a": {}}, ("/a",), {}), ({"a": []}, ("/a",), {}),
                                                 ({"a": "é"}, ("/a",), {"value": 7}),
                                                 ({"a": 12, "b": 34}, ("/a", "/b"), {"total": 3})])
def test_scalar_only_and_encoded_budgets(data, pointers, limits):
    with pytest.raises(ReadValueSelectionError) as caught:
        select(data, pointers, **limits)
    assert caught.value.code == "selection" and caught.value.args == ("Read scalar selection failed",)


@pytest.mark.asyncio
async def test_first_missing_suppression_terminal_once_and_project_before_predicate():
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a)), HttpStep(a, receipt_for(a)), HttpStep(a, receipt_for(a))))
    predicates = []
    def done(index, result):
        predicates.append(index)
        result.data["references"]["action_id"] = "predicate mutation"
        return len(predicates) == 3
    async with fixture as client:
        async with observe_read_values(client, (a,), pointers=("/references/action_id",), done=done,
                                       interval=0.001, concurrency=1, timeout=1, max_samples=5,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            observed = [event async for event in events]
        assert [e.number for e in observed] == [1, 3]
        assert observed[0].initial and len(observed[0].changes) == 1
        assert not observed[0].changes[0].after.present
        assert observed[1].terminal and observed[1].changes == () and not observed[1].initial
    assert predicates == [0, 0, 0]


@pytest.mark.asyncio
async def test_encoded_change_duplicate_input_position_and_error_retirement():
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": "0"}})), HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 0}})),
                               HttpStep(b, {}, status_code=403)))
    async with fixture as client:
        async with observe_read_values(client, (a, a, b), pointers=("/observations/accounting/pnl_quote",), done=lambda *_: True,
                                       interval=1, concurrency=1, timeout=1, max_samples=4,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            observed = [event async for event in events]
    assert [e.index for e in observed] == [0, 1, 2]
    assert all(e.initial for e in observed[:2])
    assert observed[0].changes[0].after != observed[1].changes[0].after
    assert observed[2].error is not None and not observed[2].terminal and not observed[2].initial


@pytest.mark.asyncio
async def test_projection_failure_skips_done_and_borrowed_client_survives():
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a, observations={"accounting": {}})), HttpStep(b, receipt_for(b))))
    def forbidden(*_):
        raise AssertionError("Projection failed before predicate")
    async with fixture as client:
        async with observe_read_values(client, (a,), pointers=("/observations/accounting",), done=forbidden,
                                       interval=1, concurrency=1, timeout=1, max_samples=2,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            event = await anext(events)
            assert isinstance(event.error, ReadValueSelectionError)
            assert not event.terminal and not event.initial and not event.changes
            with pytest.raises(StopAsyncIteration):
                await anext(events)
        assert await client.execute(b) == receipt_for(b)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["awaitable", "non_bool", "primary"])
async def test_predicate_faults_cleanup(kind):
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}})),))
    returned = []
    primary = RuntimeError("application")
    async def accidental():
        return True
    def done(*_):
        if kind == "primary":
            raise primary
        if kind == "non_bool":
            return 1
        returned.append(accidental())
        return returned[-1]
    async with fixture as client:
        async with observe_read_values(client, (a,), pointers=("/observations/accounting/pnl_quote",), done=done, interval=1,
                                       concurrency=1, timeout=1, max_samples=2,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            with pytest.raises(RuntimeError if kind == "primary" else TypeError) as caught:
                await anext(events)
            if kind == "primary":
                assert caught.value is primary
    assert all(inspect.getcoroutinestate(c) == inspect.CORO_CLOSED for c in returned)


def test_sync_entry_charges_pause_without_send_and_context_close_before_demand():
    a, _, _ = original_reads()
    owner = scripted_sync_client()
    with owner as client:
        with client.observe_read_values((a,), pointers=("/observations/accounting/pnl_quote",), done=lambda *_: True, interval=1,
                                        concurrency=1, timeout=0.01, max_samples=1,
                                        max_value_bytes=32, max_total_bytes=64) as events:
            time.sleep(0.03)
            with pytest.raises(CalderPollingTimeout):
                next(events)
        with client.observe_read_values((), pointers=("/observations/accounting/pnl_quote",), done=lambda *_: True, interval=1,
                                        concurrency=1, timeout=1, max_samples=1,
                                        max_value_bytes=32, max_total_bytes=64):
            pass
    assert owner.closed and owner.calls == ()


@pytest.mark.asyncio
async def test_suppressed_samples_still_use_global_cap_and_empty_has_no_sends():
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}})), HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}}))))
    async with fixture as client:
        async with observe_read_values(client, (a,), pointers=("/observations/accounting/pnl_quote",), done=lambda *_: False,
                                       interval=0.001, concurrency=1, timeout=1, max_samples=2,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            observed = [event async for event in events]
        assert len(observed) == 1 and len(fixture.calls) == 2


@pytest.mark.asyncio
async def test_c02_all_scalar_transitions_and_c03_duplicate_position_history():
    a, _, _ = original_reads()
    payloads = (receipt_for(a), receipt_for(a, observations={'accounting': {'pnl_quote': None}}), receipt_for(a, observations={'accounting': {'pnl_quote': 1}}), receipt_for(a, observations={'accounting': {'pnl_quote': 1.0}}), receipt_for(a, observations={'accounting': {'pnl_quote': '1'}}))
    fixture = scripted_client(tuple(HttpStep(a, item) for item in payloads))
    async with fixture as client:
        async with observe_read_values(client, (a,), pointers=('/observations/accounting/pnl_quote',), done=lambda *_: False,
                                       interval=0.001, concurrency=1, timeout=1, max_samples=5,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            emitted = [event async for event in events]
    assert len(emitted) == 5 and [e.number for e in emitted] == list(range(1, 6))
    assert len({e.changes[0].after for e in emitted}) == 5
    fixture = scripted_client((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}})), HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}})),
                               HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 2}})), HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}}))))
    async with fixture as client:
        async with observe_read_values(client, (a, a), pointers=('/observations/accounting/pnl_quote',), done=lambda *_: False,
                                       interval=0.001, concurrency=1, timeout=1, max_samples=4,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            emitted = [event async for event in events]
    assert [(e.index, e.number) for e in emitted] == [(0, 1), (1, 1), (0, 2)]


@pytest.mark.asyncio
async def test_c06_remote_failure_retired_then_group_deadline():
    a, b, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, {}, status_code=403),
                               HttpStep(b, receipt_for(b), started=started, release=release)))
    async with fixture as client:
        async with observe_read_values(client, (a, b), pointers=('/observations/accounting/pnl_quote',), done=lambda *_: False,
                                       interval=0.001, concurrency=1, timeout=0.03, max_samples=4,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            first = await anext(events)
            assert first.index == 0 and first.error is not None
            with pytest.raises(CalderPollingTimeout):
                await anext(events)
        assert started.is_set() and not release.is_set()
    assert fixture.closed


@pytest.mark.asyncio
async def test_c09_external_cancel_demand_drained_borrowed_client_retained():
    a, b, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, receipt_for(a), started=started, release=release), HttpStep(b, receipt_for(b))))
    async with fixture as client:
        async with observe_read_values(client, (a,), pointers=('/observations/accounting/pnl_quote',), done=lambda *_: False,
                                       interval=1, concurrency=1, timeout=1, max_samples=2,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            task = asyncio.create_task(anext(events))
            await asyncio.wait_for(started.wait(), 1)
            task.cancel('value-demand')
            with pytest.raises(asyncio.CancelledError) as caught:
                await task
            assert caught.value.args == ('value-demand',)
        assert await client.execute(b) == receipt_for(b)
    assert fixture.closed and not release._waiters


@pytest.mark.asyncio
async def test_c09_paused_consumer_not_canceled_late_demand_rejected():
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}})),))
    async with fixture as client:
        async with observe_read_values(client, (a,), pointers=('/observations/accounting/pnl_quote',), done=lambda *_: False,
                                       interval=1, concurrency=1, timeout=0.02, max_samples=2,
                                       max_value_bytes=32, max_total_bytes=64) as events:
            assert (await anext(events)).initial
            await asyncio.sleep(0.04)
            assert len(fixture.calls) == 1
            with pytest.raises(CalderPollingTimeout):
                await anext(events)
    assert fixture.closed


def test_result_type_and_invalid_json_scalar_safe_failure():
    with pytest.raises(TypeError):
        select_read_values({}, ('/observations/accounting/pnl_quote',), max_value_bytes=32, max_total_bytes=64)
    result = ExecutionResult({}, 200, 0)
    object.__setattr__(result, 'data', {'observations': {'accounting': {'pnl_quote': float('inf')}}})
    with pytest.raises(ReadValueSelectionError):
        select_read_values(result, ('/observations/accounting/pnl_quote',), max_value_bytes=32, max_total_bytes=64)
