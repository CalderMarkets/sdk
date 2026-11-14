"""Bounded finite collection and resource ownership with synthetic traffic."""
import asyncio

import pytest

from calder_markets import CalderPollingTimeout, ExecutionResult, RequestOptions, prepare_operation
from calder_markets.collection import collect_reads
from calder_markets.testing import HttpStep, scripted_client
from examples.collect_originals import original_reads


@pytest.mark.asyncio
async def test_b_completes_first_but_output_is_ordered_and_cap_holds():
    a, b, c = original_reads()
    sa, sb, sc = asyncio.Event(), asyncio.Event(), asyncio.Event()
    ra, rb = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, "a", started=sa, release=ra),
                               HttpStep(b, "b", started=sb, release=rb),
                               HttpStep(c, "c", started=sc)))
    async with fixture as client:
        task = asyncio.create_task(collect_reads(client, (a, b, c), concurrency=2, timeout=2))
        try:
            await asyncio.wait_for(sa.wait(), 1)
            await asyncio.wait_for(sb.wait(), 1)
            assert not sc.is_set() and len(fixture.calls) == 2
            rb.set()
            await asyncio.wait_for(sc.wait(), 1)
            assert not ra.is_set() and not task.done()
            ra.set()
            values = await task
            assert [item.index for item in values] == [0, 1, 2]
            assert [item.value.data for item in values] == ["a", "b", "c"]
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert fixture.closed


@pytest.mark.asyncio
async def test_partial_deadline_preserves_accepted_and_marks_unstarted():
    a, b, c = original_reads()
    fixture = scripted_client((HttpStep(a, "accepted"), HttpStep(b, {}, release=asyncio.Event())))
    async with fixture as client:
        values = await collect_reads(client, (a, b, c), concurrency=1, timeout=0.03)
        assert values[0].value.data == "accepted"
        assert isinstance(values[1].value, CalderPollingTimeout) and values[1].attempted
        assert isinstance(values[2].value, CalderPollingTimeout) and not values[2].attempted
        assert len(fixture.calls) == 2
    assert fixture.closed


@pytest.mark.asyncio
async def test_per_request_timeout_is_not_group_timeout_and_no_retry():
    from calder_markets import CalderTimeoutError
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, {}, release=asyncio.Event()), HttpStep(b, None)))
    async with fixture as client:
        values = await collect_reads(client, (a, b), concurrency=1, timeout=1,
                                     options=RequestOptions(timeout=0.02))
        assert isinstance(values[0].value, CalderTimeoutError)
        assert isinstance(values[1].value, ExecutionResult) and values[1].value.data is None
        assert all(item.attempted for item in values)


@pytest.mark.asyncio
async def test_complete_preflight_prevents_partial_send():
    a, _, _ = original_reads()
    write = prepare_operation("stop_v1_accounts__account_id__requests__request_key__stop_post",
                              path_parameters={"account_id": "a", "request_key": "b"})
    fixture = scripted_client()
    async with fixture as client:
        for operations in ((a, write), (a, {}), iter((a,))):
            with pytest.raises((ValueError, TypeError)):
                await collect_reads(client, operations, concurrency=1, timeout=1)
        for bound in (0, True, -1):
            with pytest.raises(ValueError):
                await collect_reads(client, (a,), concurrency=bound, timeout=1)
        with pytest.raises(TypeError):
            await collect_reads(client, (a,), concurrency=1, timeout=1, options={})
        assert fixture.calls == ()
        assert await collect_reads(client, (), concurrency=1, timeout=1) == ()


@pytest.mark.asyncio
async def test_duplicates_are_distinct_and_input_membership_is_frozen():
    a, _, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    inputs = [a, a]
    fixture = scripted_client((HttpStep(a, 1, started=started, release=release), HttpStep(a, 2)))
    async with fixture as client:
        task = asyncio.create_task(collect_reads(client, inputs, concurrency=1, timeout=1))
        await asyncio.wait_for(started.wait(), 1)
        inputs.clear()
        release.set()
        values = await task
        assert [item.value.data for item in values] == [1, 2]
        assert [item.index for item in values] == [0, 1]
        assert "data" not in repr(values) and "original" not in repr(values)


@pytest.mark.asyncio
async def test_external_cancel_drains_actual_waiters_and_preserves_identity():
    a, _, _ = original_reads()
    started = asyncio.Event()
    fixture = scripted_client((HttpStep(a, {}, started=started, release=asyncio.Event()),))
    async with fixture as client:
        task = asyncio.create_task(collect_reads(client, (a,), concurrency=1, timeout=2))
        await asyncio.wait_for(started.wait(), 1)
        task.cancel("caller")
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        assert caught.value.args == ("caller",)
        assert len(fixture.calls) == 1
    assert fixture.closed
