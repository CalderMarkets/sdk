"""Synthetic raw-response delivery checks; native aiohttp wire tests run separately."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import json
import asyncio
import pytest
from calder_markets import (RequestOptions, CalderClientError, CalderResponseError,
                            CalderTimeoutError, CalderTransportError, CalderPermissionError)
from calder_markets.testing import BodyChunk, RawBody, HttpStep, ScriptMismatch, scripted_client
from examples.collect_originals import original_reads


def raw(*chunks):
    return RawBody(tuple(BodyChunk(chunk) for chunk in chunks))


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["prepared", "capped", "legacy"])
@pytest.mark.parametrize("body", [b'{', b'\xff', b'{} {}', b'{} trailing'])
async def test_decode_failure_taxonomy_and_independent_original(mode, body):
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, raw=raw(body)), HttpStep(b, receipt_for(b))))
    async with fixture as client:
        with pytest.raises(CalderResponseError) as caught:
            if mode == "legacy":
                await client.read("example-account", "ordinary_order", "original-a")
            else:
                await client.execute(a, options=RequestOptions(1, 128 if mode == "capped" else None))
        assert caught.value.status == 200 and body.decode(errors="replace") not in str(caught.value)
        assert await client.execute(b) == receipt_for(b)
    assert fixture.closed and len(fixture.calls) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("success", [True, False])
async def test_split_body_exact_limit_probe_and_remainder(success):
    a, _, _ = original_reads()
    expected = receipt_for(a, quantity="0.010000")
    payload = json.dumps(expected).encode()
    limit = len(payload) if success else len(payload) - 1
    fixture = scripted_client((HttpStep(a, raw=raw(payload[:3], payload[3:])),))
    async with fixture as client:
        if success:
            assert await client.execute(a, options=RequestOptions(1, limit)) == expected
        else:
            with pytest.raises(CalderResponseError):
                await client.execute(a, options=RequestOptions(1, limit))
    assert fixture.closed


@pytest.mark.asyncio
async def test_empty_whitespace_null_and_prefix_fault_require_eof():
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, raw=RawBody(())), HttpStep(a, raw=raw(b' \n')),
                               HttpStep(a, raw=raw(b'null')), HttpStep(a, raw=RawBody((
                                   BodyChunk(b'{}'), BodyChunk(fault="disconnect"))))))
    async with fixture as client:
        for _ in range(3):
            with pytest.raises(CalderResponseError):
                await client.execute(a)
        with pytest.raises(CalderResponseError) as caught:
            await client.execute(a)
        assert caught.value.status == 200


@pytest.mark.asyncio
@pytest.mark.parametrize("cap", [None, 64])
async def test_absolute_body_timeout_and_cancellation_have_started_witnesses(cap):
    a, b, _ = original_reads()
    waiting, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, raw=RawBody((BodyChunk(b'{'),
                               BodyChunk(b'}', started=waiting, release=release)))), HttpStep(b, receipt_for(b))))
    async with fixture as client:
        task = asyncio.create_task(client.execute(a, options=RequestOptions(0.03, cap)))
        await asyncio.wait_for(waiting.wait(), 1)
        with pytest.raises(CalderTimeoutError) as caught:
            await task
        assert caught.value.status == 200 and not release.is_set()
        assert await client.execute(b) == receipt_for(b)
    assert fixture.closed
    # Inspect the internal waiter after checking the public outcome.
    assert not release._waiters


@pytest.mark.asyncio
async def test_cancel_same_task_identity_and_tail_abandonment():
    a, b, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, raw=RawBody((BodyChunk(b'{}'),
                               BodyChunk(fault="disconnect", started=started, release=release)))), HttpStep(b, receipt_for(b))))
    async with fixture as client:
        task = asyncio.create_task(client.execute(a))
        await asyncio.wait_for(started.wait(), 1)
        task.cancel("cancel-at-body")
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        assert caught.value.args == ("cancel-at-body",)
        assert await client.execute(b) == receipt_for(b)
    assert not release._waiters and fixture.closed


@pytest.mark.asyncio
async def test_status_and_cap_overflow_never_fetch_later_tail():
    a, _, _ = original_reads()
    unread, tail = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, raw=RawBody((BodyChunk(b'{}', started=unread),)), status_code=403),
                               HttpStep(a, raw=RawBody((BodyChunk(b'123456'),
                                                       BodyChunk(fault="disconnect", started=tail))))))
    async with fixture as client:
        with pytest.raises(CalderPermissionError):
            await client.execute(a)
        with pytest.raises(CalderResponseError):
            await client.execute(a, options=RequestOptions(1, 2))
    assert unread.is_set() and not tail.is_set() and fixture.closed


@pytest.mark.asyncio
async def test_raw_cursors_concurrent_completion_not_invocation_order():
    a, b, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, raw=RawBody((BodyChunk(json.dumps(receipt_for(a, observations={"cycle_number": 1})).encode(), started=started, release=release),))),
                               HttpStep(b, raw=raw(json.dumps(receipt_for(b, observations={"cycle_number": 2})).encode()))))
    async with fixture as client:
        first = asyncio.create_task(client.execute(a))
        await asyncio.wait_for(started.wait(), 1)
        assert await client.execute(b) == receipt_for(b, observations={"cycle_number": 2}) and not first.done()
        release.set()
        assert await first == receipt_for(a, observations={"cycle_number": 1})
    assert [path.split('/')[-1] for _, path in fixture.calls] == ['original-a', 'original-b']


def test_raw_input_modes_bounds_and_safe_repr():
    a, _, _ = original_reads()
    invalid = [lambda: BodyChunk(b''), lambda: BodyChunk(bytearray(b'secret')),
               lambda: BodyChunk(b'x', fault='timeout'), lambda: BodyChunk(fault='other'),
               lambda: BodyChunk(b'x', release=object()),
               lambda: RawBody((BodyChunk(fault='timeout'), BodyChunk(b'x'))),
               lambda: RawBody((BodyChunk(b'x'),) * 257),
               lambda: RawBody((BodyChunk(b'x' * (2**20 + 1)),)),
               lambda: HttpStep(a, None, raw=raw(b'null')), lambda: HttpStep(a, raw=None),
               lambda: HttpStep(a, raw=raw(b'null'), fault='timeout')]
    for construct in invalid:
        with pytest.raises((TypeError, ValueError)) as caught:
            construct()
        assert 'secret' not in str(caught.value)
    assert 'secret' not in repr(raw(b'secret'))
    assert HttpStep(a, None).reply is None


@pytest.mark.asyncio
async def test_source_internal_one_gate_partial_cursor_sticky_fault_and_cache():
    # Inspect internal cursor state alongside public response outcomes.
    from calder_markets.testing import _Response
    a, _, _ = original_reads()
    marker = asyncio.Event()
    fixture = scripted_client((HttpStep(a, raw=RawBody((BodyChunk(b'1234', started=marker),
                                                       BodyChunk(fault='disconnect')))),))
    response = _Response(fixture._steps[0], 1)
    async with response:
        assert await response.read(0) == b'' and not marker.is_set()
        assert await response.read(2) == b'12' and marker.is_set()
        marker.clear()
        assert await response.read(2) == b'34' and not marker.is_set()
        with pytest.raises(ConnectionResetError) as first:
            await response.read(1)
        with pytest.raises(ConnectionResetError) as second:
            await response.read(1)
        assert second.value is first.value


@pytest.mark.asyncio
async def test_entry_body_share_one_absolute_deadline_source_internal(monkeypatch):
    from calder_markets.testing import _Response
    a, _, _ = original_reads()
    entered, release_entry = asyncio.Event(), asyncio.Event()
    body_started, release_body = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, raw=RawBody((BodyChunk(b'1', started=body_started,
                                    release=release_body),)), started=entered, release=release_entry),))
    response = _Response(fixture._steps[0], 0.06)
    async def run():
        async with response:
            return await response.json()
    task = asyncio.create_task(run())
    await asyncio.wait_for(entered.wait(), 1)
    original_deadline = response._deadline
    await asyncio.sleep(0.02)
    release_entry.set()
    await asyncio.wait_for(body_started.wait(), 1)
    assert response._deadline == original_deadline
    with pytest.raises(TimeoutError):
        await task
    assert response.closed and not release_body._waiters


@pytest.mark.asyncio
async def test_source_internal_cache_reuses_completed_bounded_cursor(monkeypatch):
    from calder_markets.testing import _Response
    from calder_markets.transport import _bounded_body
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, raw=raw(b'{"x":', b'false}')),))
    response = _Response(fixture._steps[0], 1)
    async with response:
        await _bounded_body(response, 11)
        assert response._body == b'{"x":false}'
        async def forbidden(*_):
            raise AssertionError('cache path reread response')
        monkeypatch.setattr(response, 'read', forbidden)
        assert await response.json() == {'x': False}
        assert await response.json() == {'x': False}


@pytest.mark.asyncio
async def test_source_internal_raw_eof_probe_does_not_restart_expired_deadline():
    from calder_markets.testing import _Response
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, raw=raw(b'1')),))
    response = _Response(fixture._steps[0], 0.01)
    async with response:
        assert await response.read(1) == b'1'
        await asyncio.sleep(0.02)
        assert await response.read(0) == b''
        with pytest.raises(TimeoutError):
            await response.read(1)
