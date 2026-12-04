"""Exact-key finite conversations and sticky request matching."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import json
import asyncio
import pytest
from calder_markets import CalderClientError, CalderResponseError, prepare_operation
from calder_markets.testing import (BodyChunk, RawBody, HttpConversation, HttpStep,
                                    ScriptMismatch, scripted_client)
from examples.collect_originals import original_reads
from examples.concurrent_original_conversations import demonstrate
from examples.offline_workflow import operations


@pytest.mark.asyncio
@pytest.mark.parametrize("reverse", [False, True])
async def test_independent_application_interleavings(reverse):
    result = await demonstrate(reverse)
    assert result['closed'] and result['retained_status'] == 200
    assert sorted(len(facts) for facts in result['observed']) == [1, 3]


@pytest.mark.asyncio
async def test_same_key_claim_before_gate_and_distinct_fresh_raw_cursors():
    a, b, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client(http_conversations=(
        HttpConversation((HttpStep(a, raw=RawBody((BodyChunk(json.dumps(receipt_for(a, observations={"cycle_number": 1})).encode(), started=started, release=release),))),
                          HttpStep(a, raw=RawBody((BodyChunk(json.dumps(receipt_for(a, observations={"cycle_number": 2})).encode()),))))),
        HttpConversation((HttpStep(b, receipt_for(b, observations={"cycle_number": 3})),))))
    async with fixture as client:
        first = asyncio.create_task(client.execute(a))
        await asyncio.wait_for(started.wait(), 1)
        assert await client.execute(a) == receipt_for(a, observations={"cycle_number": 2})
        assert await client.execute(b) == receipt_for(b, observations={"cycle_number": 3})
        assert not first.done()
        release.set()
        assert await first == receipt_for(a, observations={"cycle_number": 1})
    assert len(fixture.calls) == 3 and fixture.closed


def test_conversation_admission_rejects_empty_mixed_duplicate_keys_and_nonfinite():
    a, b, _ = original_reads()
    for create in (lambda: HttpConversation(()), lambda: HttpConversation((HttpStep(a, receipt_for(a)), HttpStep(b, receipt_for(b)))),
                   lambda: HttpConversation(iter((HttpStep(a, receipt_for(a)),))),
                   lambda: scripted_client((HttpStep(a, receipt_for(a)),), http_conversations=(HttpConversation((HttpStep(a, receipt_for(a)),)),)),
                   lambda: scripted_client(http_conversations=(HttpConversation((HttpStep(a, receipt_for(a)),)),
                                                                HttpConversation((HttpStep(a, receipt_for(a, observations={"cycle_number": 2})),))))):
        with pytest.raises((ValueError, TypeError)) as caught:
            create()
        assert 'original-a' not in str(caught.value)


@pytest.mark.asyncio
async def test_supported_same_path_different_body_and_canonical_duplicate():
    submit, _, _ = operations()
    wire = submit.render()
    body = wire['body']
    other = prepare_operation(submit.operation_id, path_parameters={'account_id': 'example-account'},
                              body={**body, 'request_key': 'other-original'})
    fixture = scripted_client(http_conversations=(HttpConversation((HttpStep(submit, receipt_for(submit)),)),
                                                   HttpConversation((HttpStep(other, receipt_for(other)),))))
    async with fixture as client:
        assert await client.execute(other) == receipt_for(other)
        assert await client.execute(submit) == receipt_for(submit)
    equal = prepare_operation(submit.operation_id, path_parameters={'account_id': 'example-account'},
                              body=dict(reversed(tuple(body.items()))))
    with pytest.raises(ValueError):
        scripted_client(http_conversations=(HttpConversation((HttpStep(submit, receipt_for(submit)),)),
                                             HttpConversation((HttpStep(equal, receipt_for(equal, observations={"cycle_number": 2})),))))


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ['unknown', 'exhausted', 'unused'])
async def test_sticky_and_every_slot_required_after_normalized_errors(scenario):
    a, b, _ = original_reads()
    fixture = scripted_client(http_conversations=(HttpConversation((HttpStep(a, receipt_for(a, observations={"cycle_number": 1})), HttpStep(a, receipt_for(a, observations={"cycle_number": 2})))),))
    with pytest.raises(ScriptMismatch):
        async with fixture as client:
            assert await client.execute(a) == receipt_for(a, observations={"cycle_number": 1})
            if scenario != 'unused':
                if scenario == 'exhausted':
                    assert await client.execute(a) == receipt_for(a, observations={"cycle_number": 2})
                with pytest.raises(CalderClientError):
                    await client.execute(b if scenario == 'unknown' else a)
                with pytest.raises(ScriptMismatch):
                    fixture.assert_complete()
    assert fixture.closed


@pytest.mark.asyncio
async def test_cancel_claim_not_rolled_back_raw_error_sibling_and_explicit_next():
    a, b, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client(http_conversations=(HttpConversation((
        HttpStep(a, raw=RawBody((BodyChunk(b'{}', started=started, release=release),))),
        HttpStep(a, raw=RawBody((BodyChunk(b'{'),))), HttpStep(a, receipt_for(a, observations={"cycle_number": 3})))),
        HttpConversation((HttpStep(b, receipt_for(b, observations={"cycle_number": 4})),))))
    async with fixture as client:
        task = asyncio.create_task(client.execute(a))
        await asyncio.wait_for(started.wait(), 1)
        task.cancel('slot-consumed')
        with pytest.raises(asyncio.CancelledError):
            await task
        with pytest.raises(CalderResponseError):
            await client.execute(a)
        assert await client.execute(b) == receipt_for(b, observations={"cycle_number": 4})
        assert await client.execute(a) == receipt_for(a, observations={"cycle_number": 3})
    assert len(fixture.calls) == 4 and not release._waiters


@pytest.mark.asyncio
async def test_default_strict_still_rejects_cross_key_order_and_primary_identity():
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a)), HttpStep(b, receipt_for(b))))
    primary = ValueError('application')
    with pytest.raises(ValueError) as caught:
        async with fixture as client:
            with pytest.raises(CalderClientError):
                await client.execute(b)
            raise primary
    assert caught.value is primary and fixture.closed
    assert primary.__notes__ == ['Synthetic transcript incomplete during cleanup']


@pytest.mark.asyncio
async def test_unmatched_supported_body_is_sticky_not_path_only():
    submit, _, _ = operations()
    third = prepare_operation(submit.operation_id, path_parameters={'account_id': 'example-account'},
                              body={**submit.render()['body'], 'request_key': 'third-original'})
    fixture = scripted_client(http_conversations=(HttpConversation((HttpStep(submit, receipt_for(submit)),)),))
    with pytest.raises(ScriptMismatch):
        async with fixture as client:
            with pytest.raises(CalderClientError):
                await client.execute(third)
    assert fixture.closed and fixture.calls == ()
