"""Strict real-client fixture behavior, including normalized sticky failures."""
import asyncio

import pytest

from calder_markets import CalderClientError, CalderResponseError, CalderTimeoutError, prepare_operation
from calder_markets.collection import collect_reads
from calder_markets.testing import CommonStreamScript, HttpStep, ScriptMismatch, StreamFrame, scripted_client
from examples.collect_originals import original_reads
from examples.offline_workflow import demonstrate, demonstrate_uncertain, operations


@pytest.mark.asyncio
async def test_existing_observed_and_unknown_contracts_without_global_session(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("Unexpected live session creation")
    monkeypatch.setattr("aiohttp.ClientSession", forbidden)
    result = await demonstrate()
    assert result["observed"] == {"observation": "synthetic"}
    assert result["methods"] == ["POST", "GET", "POST"]
    assert result["retained"]["config"]["amount"] == "0.1000"
    result = await demonstrate_uncertain()
    assert result["outcome"] == "unknown" and result["methods"] == ["POST", "GET"]
    assert result["paths"][1].endswith("/example-caller-reference")


@pytest.mark.asyncio
async def test_mismatch_cannot_be_swallowed_by_collection_normalization():
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, {}),))
    with pytest.raises(ScriptMismatch):
        async with fixture as client:
            result = await collect_reads(client, (b,), concurrency=1, timeout=1)
            assert isinstance(result[0].value, CalderClientError)
            with pytest.raises(ScriptMismatch):
                fixture.assert_complete()
    assert fixture.closed and fixture.calls == ()


@pytest.mark.asyncio
async def test_exhausted_http_and_unopened_stream_fail_normal_exit():
    a, _, _ = original_reads()
    with pytest.raises(ScriptMismatch):
        async with scripted_client() as client:
            with pytest.raises(CalderClientError):
                await client.execute(a)
    with pytest.raises(ScriptMismatch):
        async with scripted_client(common_streams=(CommonStreamScript("a", "b", ()),)):
            pass
    with pytest.raises(ScriptMismatch):
        async with scripted_client((HttpStep(a, {}),)):
            pass


@pytest.mark.asyncio
async def test_concurrent_factories_detach_reply_and_do_not_share_cursors():
    a, _, _ = original_reads()
    body = {"nested": [None, "0.0100", True]}
    first = scripted_client((HttpStep(a, body),))
    second = scripted_client((HttpStep(a, {"other": 2}),))
    body["nested"].clear()
    async with first as one, second as two:
        x, y = await asyncio.gather(one.execute(a), two.execute(a))
        assert x == {"nested": [None, "0.0100", True]} and y == {"other": 2}
        first.assert_complete()
        second.assert_complete()
        assert not first.closed and first.calls == second.calls
    assert first.closed and second.closed
    with pytest.raises(RuntimeError):
        async with first:
            pass


@pytest.mark.asyncio
async def test_real_byte_cap_and_cached_json_null():
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, {"s": "x" * 40}), HttpStep(a, None)))
    from calder_markets import RequestOptions
    async with fixture as client:
        with pytest.raises(CalderResponseError):
            await client.execute(a, options=RequestOptions(max_response_bytes=8))
        assert await client.execute(a, options=RequestOptions(max_response_bytes=4)) is None


@pytest.mark.asyncio
async def test_gate_enforces_elapsed_request_timeout_not_only_injected_fault():
    from calder_markets import RequestOptions
    a, _, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, {}, started=started, release=release),))
    async with fixture as client:
        with pytest.raises(CalderTimeoutError):
            await client.execute(a, options=RequestOptions(timeout=0.02))
        assert started.is_set() and not release.is_set()
        fixture.assert_complete()
    assert fixture.closed


@pytest.mark.asyncio
async def test_stream_frames_use_native_decoder_and_early_close_abandons_tail():
    frames = [StreamFrame("text", '{"n":1}'), StreamFrame("text", "unused tail")]
    fixture = scripted_client(common_streams=(CommonStreamScript("a", "b", frames),))
    frames.clear()
    async with fixture as client:
        async with await client.stream("a", "b") as stream:
            assert await stream.receive() == {"n": 1}
        fixture.assert_complete()
    assert fixture.closed


@pytest.mark.asyncio
async def test_exhausted_stream_sticks_even_after_native_error_is_caught():
    fixture = scripted_client(common_streams=(CommonStreamScript("a", "b", ()),))
    with pytest.raises(ScriptMismatch):
        async with fixture as client:
            async with await client.stream("a", "b") as stream:
                with pytest.raises(CalderClientError):
                    await stream.receive()
    assert fixture.closed


@pytest.mark.asyncio
async def test_primary_and_cancellation_preserved_with_unused_diagnostic():
    a, _, _ = original_reads()
    for primary in (RuntimeError("caller"), asyncio.CancelledError("caller")):
        fixture = scripted_client((HttpStep(a, {}),))
        with pytest.raises(type(primary)) as caught:
            async with fixture:
                raise primary
        assert caught.value is primary
        assert caught.value.__notes__ == ["Synthetic transcript incomplete during cleanup"]
        assert fixture.closed


@pytest.mark.asyncio
async def test_exact_scalar_matching_not_python_bool_int_equality():
    # Probe the private session boundary to exercise scalar semantics unavailable
    # as freely authored bodies in the retained public seven-operation schema.
    submit, _, _ = operations()
    fixture = scripted_client((HttpStep(submit, {}),))
    with pytest.raises(ScriptMismatch):
        async with fixture as client:
            rendered = submit.render()
            body = rendered["body"]
            body["config"]["amount"] = True
            with pytest.raises(ScriptMismatch):
                fixture._session.request("POST", "https://offline.invalid" + rendered["path"],
                                         json=body, allow_redirects=False)
    assert fixture.closed
    from calder_markets.testing import _encoded
    assert _encoded({"n": True}) != _encoded({"n": 1})
    assert _encoded({}) != _encoded({"n": None})


def test_script_validation_is_closed_and_safe_repr():
    a, _, _ = original_reads()
    for kwargs in ({}, {"reply": None, "fault": "timeout"}, {"fault": "other"},
                   {"reply": {}, "status_code": True}, {"reply": {}, "status_code": 600}):
        with pytest.raises((ValueError, TypeError)):
            HttpStep(a, **kwargs)
    for args in (("text", None), ("closed", "payload"), ("binary", None)):
        with pytest.raises(ValueError):
            StreamFrame(*args)
    assert "original-a" not in repr(HttpStep(a, {"private": "hidden"}))
    assert "hidden" not in repr(HttpStep(a, {"private": "hidden"}))
    assert "secret" not in repr(CommonStreamScript("secret", "secret", ()))


@pytest.mark.asyncio
async def test_script_mismatch_precedes_ordinary_cleanup_failure(monkeypatch):
    a, _, _ = original_reads()
    fixture = scripted_client((HttpStep(a, {}),))
    async def fail_close():
        fixture._session.closed = True
        raise RuntimeError("ordinary close failure")
    monkeypatch.setattr(fixture._session, "close", fail_close)
    with pytest.raises(ScriptMismatch):
        async with fixture:
            pass
    assert fixture.closed


@pytest.mark.asyncio
async def test_fresh_cancel_during_fixture_cleanup_is_not_swallowed(monkeypatch):
    fixture = scripted_client()
    entered, release = asyncio.Event(), asyncio.Event()
    original = fixture._session.close
    async def slow_close():
        entered.set()
        await release.wait()
        await original()
    monkeypatch.setattr(fixture._session, "close", slow_close)
    async def caller():
        async with fixture:
            raise ValueError("ordinary primary")
    task = asyncio.create_task(caller())
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel("fresh")
    release.set()
    with pytest.raises(asyncio.CancelledError) as caught:
        await task
    assert caught.value.args == ("fresh",) and fixture.closed


@pytest.mark.asyncio
async def test_canceled_frame_gate_drains_waiters_without_releasing_script_event():
    started, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client(common_streams=(CommonStreamScript("a", "b", (
        StreamFrame("text", '{}', started=started, release=release),
    )),))
    async with fixture as client:
        stream = await client.stream("a", "b")
        task = asyncio.create_task(stream.receive())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel("frame caller")
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stream.closed and not release.is_set()
        assert not release._waiters
        fixture.assert_complete()
    assert fixture.closed


@pytest.mark.asyncio
async def test_raw_and_conversation_extensions_keep_async_owner_single_use():
    from calder_markets import prepare_operation
    from calder_markets.testing import BodyChunk, RawBody, HttpConversation
    operation = prepare_operation("read_v1_accounts__account_id__requests__request_key__get",
                                  path_parameters={"account_id": "a", "request_key": "k"})
    fixture = scripted_client(http_conversations=(HttpConversation((
        HttpStep(operation, raw=RawBody((BodyChunk(b'null'),))),)),))
    async with fixture as client:
        assert await client.execute(operation) is None
    with pytest.raises(RuntimeError):
        await fixture.__aenter__()
    assert fixture.closed and len(fixture.calls) == 1
