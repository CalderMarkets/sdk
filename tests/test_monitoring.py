"""Intermediate observations, pressure and explicit caller retirement policy."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import asyncio
import inspect

import pytest

from calder_markets import CalderClientError, CalderPollingTimeout, ExecutionResult
from calder_markets.monitoring import monitor_reads
from calder_markets.testing import HttpStep, scripted_client
from examples.collect_originals import original_reads
from examples.follow_originals import demonstrate, stop_early


@pytest.mark.asyncio
async def test_terminal_error_and_continuing_sibling_are_all_delivered():
    samples = await demonstrate()
    assert [(x["index"], x["number"], x["error"]) for x in samples] == [
        (0, 1, False), (1, 1, True), (0, 2, False),
    ]
    assert samples[-1]["data"]["worker"]["state"] == "completed"
    assert await stop_early() == {"first": 0, "closed": True}


@pytest.mark.asyncio
async def test_rotating_admission_with_more_inputs_than_slots():
    from calder_markets import prepare_operation
    inputs = tuple(prepare_operation("read_request",
                                    path_parameters={**{"account_id": "a", "request_key": str(i)}, "task": "ordinary_order"}) for i in range(4))
    fixture = scripted_client(tuple(HttpStep(op, receipt_for(op, observations={"cycle_number": 1})) for op in inputs) +
                              tuple(HttpStep(op, receipt_for(op, observations={"cycle_number": 2})) for op in inputs))
    async with fixture as client:
        async with monitor_reads(client, inputs, done=lambda i, r: r.data["observations"]["cycle_number"] == 2,
                                 interval=0.001, concurrency=1, timeout=2, max_samples=8) as samples:
            values = [sample async for sample in samples]
        assert [v.outcome.index for v in values] == [0, 1, 2, 3, 0, 1, 2, 3]
        assert [v.number for v in values] == [1, 1, 1, 1, 2, 2, 2, 2]


@pytest.mark.asyncio
async def test_paused_body_is_not_canceled_and_late_queued_success_is_rejected():
    a, b, _ = original_reads()
    sb = asyncio.Event()
    fixture = scripted_client((HttpStep(a, receipt_for(a)), HttpStep(b, receipt_for(b), started=sb)))
    async with fixture as client:
        async with monitor_reads(client, (a, b), done=lambda *_: True, interval=1,
                                 concurrency=2, timeout=0.03, max_samples=3) as samples:
            first = await anext(samples)
            assert first.outcome.index == 0
            await asyncio.wait_for(sb.wait(), 1)
            await asyncio.sleep(0.05)  # Only deadline crossing, not ordering evidence.
            body_completed = True
            with pytest.raises(CalderPollingTimeout):
                await anext(samples)
            assert body_completed
    assert fixture.closed


@pytest.mark.asyncio
async def test_known_exhaustion_and_cap_win_on_late_resumption():
    a, _, _ = original_reads()
    for terminal in (True, False):
        fixture = scripted_client((HttpStep(a, receipt_for(a)),))
        async with fixture as client:
            async with monitor_reads(client, (a,), done=lambda *_: terminal, interval=1,
                                     concurrency=1, timeout=0.02, max_samples=1) as samples:
                assert isinstance((await anext(samples)).outcome.value, ExecutionResult)
                await asyncio.sleep(0.04)
                with pytest.raises(StopAsyncIteration):
                    await anext(samples)
        assert fixture.closed


@pytest.mark.asyncio
async def test_predicate_programmer_error_drains_inflight_sibling():
    a, b, _ = original_reads()
    sa, sb = asyncio.Event(), asyncio.Event()
    ra = asyncio.Event()
    fixture = scripted_client((HttpStep(a, receipt_for(a), started=sa, release=ra),
                               HttpStep(b, receipt_for(b), started=sb, release=asyncio.Event())))
    primary = RuntimeError("caller policy")
    def fail(*args):
        raise primary
    async with fixture as client:
        async with monitor_reads(client, (a, b), done=fail, interval=1, concurrency=2,
                                 timeout=2, max_samples=3) as samples:
            task = asyncio.create_task(anext(samples))
            await asyncio.wait_for(sa.wait(), 1)
            await asyncio.wait_for(sb.wait(), 1)
            ra.set()
            with pytest.raises(RuntimeError) as caught:
                await task
            assert caught.value is primary
        assert all(response.closed for response in fixture._session._responses)


@pytest.mark.asyncio
async def test_async_or_truthy_non_bool_predicates_reject_and_close_coroutine():
    a, _, _ = original_reads()
    coroutines = []
    async def accidental():
        return True
    def create(*args):
        result = accidental()
        coroutines.append(result)
        return result
    for predicate in (create, lambda *_: 1):
        async with scripted_client((HttpStep(a, receipt_for(a)),)) as client:
            async with monitor_reads(client, (a,), done=predicate, interval=1, concurrency=1,
                                     timeout=1, max_samples=1) as samples:
                with pytest.raises(TypeError):
                    await anext(samples)
    assert all(inspect.getcoroutinestate(value) == inspect.CORO_CLOSED for value in coroutines)


@pytest.mark.asyncio
async def test_no_rearm_behind_paused_consumer_and_context_is_single_use():
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a)),))
    async with fixture as client:
        context = monitor_reads(client, (a,), done=lambda *_: False, interval=0.001,
                                concurrency=1, timeout=1, max_samples=20)
        with pytest.raises(RuntimeError):
            await anext(context)
        async with context as samples:
            await anext(samples)
            # No demand means no second read even after the interval elapses.
            await asyncio.sleep(0.01)
            assert len(fixture.calls) == 1
        with pytest.raises(RuntimeError):
            await anext(context)
        with pytest.raises(RuntimeError):
            async with context:
                pass


@pytest.mark.asyncio
async def test_monitored_inputs_and_settings_reject_before_io():
    _, _, connection = original_reads()
    async with scripted_client() as client:
        with pytest.raises(ValueError):
            monitor_reads(client, (connection,), done=lambda *_: True, interval=1,
                          concurrency=1, timeout=1, max_samples=1)
        with pytest.raises(ValueError):
            monitor_reads(client, (), done=lambda *_: True, interval=0,
                          concurrency=1, timeout=1, max_samples=1)
        context = monitor_reads(client, (), done=lambda *_: True, interval=1,
                                concurrency=1, timeout=1, max_samples=1)
        async with context as samples:
            assert [item async for item in samples] == []


@pytest.mark.asyncio
async def test_deadline_starts_on_context_entry_before_first_demand():
    a, _, _ = original_reads()
    fixture = scripted_client()
    async with fixture as client:
        async with monitor_reads(client, (a,), done=lambda *_: True, interval=1,
                                 concurrency=1, timeout=0.01, max_samples=1) as samples:
            await asyncio.sleep(0.03)
            with pytest.raises(CalderPollingTimeout):
                await anext(samples)
        assert fixture.calls == ()


@pytest.mark.asyncio
async def test_context_exit_cancels_and_drains_outstanding_demand():
    a, _, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, receipt_for(a), started=started, release=release),))
    async with fixture as client:
        async with monitor_reads(client, (a,), done=lambda *_: False, interval=1,
                                 concurrency=1, timeout=2, max_samples=3) as samples:
            task = asyncio.create_task(anext(samples))
            await asyncio.wait_for(started.wait(), 1)
        assert task.done() and task.cancelled()
        assert all(response.closed for response in fixture._session._responses)
        assert not release.is_set() and not release._waiters
    assert fixture.closed
