"""Public flat methods, context ownership and legacy dictionary compatibility."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import json
import asyncio
import inspect

import pytest

from calder_markets import CalderClient, CalderClientError
from calder_markets.client import CalderClientError as CompatibleError
from conftest import Reply, StreamConnection, text_frame
from examples.typed_configuration import timed_configuration


@pytest.mark.asyncio
async def test_read_status_stream_is_one_owned_journey(client, sessions):
    async with client as opened:
        assert opened is client
        session = sessions[0]
        retained = request_receipt("acct.1", "ordinary_order", "kept-7", quantity="0.1000")
        session.replies.append(Reply(retained))
        connection = StreamConnection([text_frame(json.dumps(stream_receipt("acct.1", "ordinary_order", "kept-7")))])
        session.connections.append(connection)
        readback = await client.read("acct.1", "ordinary_order", "kept-7")
        assert readback == retained and readback is not retained
        async with await client.stream("acct.1", "ordinary_order", "kept-7") as stream:
            assert await stream.receive() == stream_receipt("acct.1", "ordinary_order", "kept-7")
        assert connection.close_count == 1
        assert [(r.method, r.url, r.body) for r in session.sent] == [
            ("GET", "https://scoped.invalid/v4/accounts/acct.1/requests/ordinary_order/kept-7", None)
        ]
        assert session.sockets == [(
            "wss://scoped.invalid/v4/accounts/acct.1/requests/ordinary_order/kept-7/stream",
            2**20, {"Authorization": "Bearer synthetic-bearer"},
        )]
    assert session.closed
    assert client._router is None
    assert client._session is None


@pytest.mark.asyncio
async def test_open_twice_does_not_replace_session(client, sessions):
    async with client:
        with pytest.raises(RuntimeError, match="already open"):
            await client.__aenter__()
        assert len(sessions) == 1
        assert not sessions[0].closed
    assert sessions[0].close_count == 1


@pytest.mark.asyncio
async def test_close_is_idempotent_and_reopen_uses_new_session(client, sessions):
    await client.close()
    async with client:
        sessions[0].replies.append(Reply(request_receipt("acct", "ordinary_order", "request", quantity="1.0000")))
        assert await client.read("acct", "ordinary_order", "request") == request_receipt("acct", "ordinary_order", "request", quantity="1.0000")
        await client.close()
        await client.close()
        with pytest.raises(RuntimeError):
            await client.read("acct", "ordinary_order", "request")
    assert sessions[0].close_count == 1
    async with client:
        sessions[1].replies.append(Reply(request_receipt("acct", "ordinary_order", "request", quantity="2.0000")))
        assert await client.read("acct", "ordinary_order", "request") == request_receipt("acct", "ordinary_order", "request", quantity="2.0000")
    assert len(sessions) == 2
    assert sessions[1].close_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("name,args", [
    ("read", ("acct", "ordinary_order", "request")), ("stream", ("acct", "ordinary_order", "request")),
    ("connection_check", ("acct",)),
    ("submit_timed", ("acct", "request", timed_configuration())),
])
async def test_no_implicit_session(name, args, client, sessions):
    with pytest.raises(RuntimeError, match="async context"):
        await getattr(client, name)(*args)
    assert sessions == []


@pytest.mark.asyncio
async def test_context_closes_after_application_error(client, sessions):
    with pytest.raises(LookupError):
        async with client:
            raise LookupError("application failure")
    assert sessions[0].close_count == 1
    assert client._router is None


@pytest.mark.asyncio
async def test_caller_cancellation_is_not_a_client_error(client, sessions):
    async with client:
        sessions[0].replies.append(asyncio.CancelledError())
        with pytest.raises(asyncio.CancelledError):
            await client.submit_timed("acct", "caller-id", timed_configuration())
        assert len(sessions[0].sent) == 1
        assert sessions[0].sent[0].body["request_key"] == "caller-id"


def test_existing_error_import_is_same_class():
    assert CompatibleError is CalderClientError


def test_default_and_keyword_only_constructor_shape():
    signature = inspect.signature(CalderClient)
    assert list(signature.parameters) == ["endpoint", "bearer_token", "allow_loopback_http"]
    flag = signature.parameters["allow_loopback_http"]
    assert flag.default is False
    assert flag.kind is inspect.Parameter.KEYWORD_ONLY


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, [], [None, False], "opaque", 42, False])
async def test_scalar_success_is_rejected_without_replay(client, sessions, value):
    from calder_markets import CalderResponseError
    async with client:
        response = Reply(value)
        sessions[0].replies.append(response)
        with pytest.raises(CalderResponseError):
            await client.read("acct", "ordinary_order", "original")
        assert response.closed and len(sessions[0].sent) == 1


@pytest.mark.asyncio
async def test_two_clients_keep_origin_bearer_and_session_separate(sessions):
    first = CalderClient("https://first.invalid/", "synthetic-first")
    second = CalderClient("https://second.invalid", "synthetic-second")
    async with first, second:
        sessions[0].replies.append(Reply(request_receipt("acct", "ordinary_order", "original")))
        sessions[1].replies.append(Reply(request_receipt("acct", "ordinary_order", "original")))
        assert await first.read("acct", "ordinary_order", "original") == request_receipt("acct", "ordinary_order", "original")
        assert await second.read("acct", "ordinary_order", "original") == request_receipt("acct", "ordinary_order", "original")
        assert sessions[0].sent[0].url == "https://first.invalid/v4/accounts/acct/requests/ordinary_order/original"
        assert sessions[1].sent[0].url == "https://second.invalid/v4/accounts/acct/requests/ordinary_order/original"
        assert sessions[0].sent[0].headers == {"Authorization": "Bearer synthetic-first"}
        assert sessions[1].sent[0].headers == {"Authorization": "Bearer synthetic-second"}
    assert all(s.closed and s.close_count == 1 for s in sessions)


@pytest.mark.asyncio
async def test_explicit_read_after_uncertain_write_uses_same_original_reference(client, sessions):
    async with client:
        session = sessions[0]
        session.replies.extend([ConnectionResetError(), Reply(request_receipt("acct", "timed", "caller-original"))])
        with pytest.raises(CalderClientError):
            await client.submit_timed("acct", "caller-original", timed_configuration())
        assert len(session.sent) == 1
        assert await client.read_timed("acct", "caller-original") == request_receipt("acct", "timed", "caller-original")
        assert [(s.method, s.url) for s in session.sent] == [
            ("POST", "https://scoped.invalid/v4/accounts/acct/timed-orders"),
            ("GET", "https://scoped.invalid/v4/accounts/acct/requests/timed/caller-original"),
        ]
        assert session.sent[0].body["request_key"] == "caller-original"


class InterruptedClose:
    """Controlled session ownership using a synthetic session, not native aiohttp."""
    def __init__(self):
        self.closed = False
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.calls = 0
        self.fail = None

    async def close(self):
        self.calls += 1
        self.started.set()
        await self.release.wait()
        if self.fail is not None:
            raise self.fail
        self.closed = True


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [True, False])
async def test_interrupted_client_close_retains_target_until_explicit_reclose(client, sessions, cancel):
    from calder_markets import CalderTransportError
    await client.__aenter__()
    target = InterruptedClose()
    client._session = target
    closing = asyncio.create_task(client.close())
    await target.started.wait()
    assert client._router is None
    with pytest.raises(RuntimeError):
        await client.read("acct", "ordinary_order", "original")
    with pytest.raises(RuntimeError):
        await client.__aenter__()
    if cancel:
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing
    else:
        target.fail = OSError("private cleanup text")
        target.release.set()
        with pytest.raises(CalderTransportError) as caught:
            await closing
        assert caught.value.__context__ is None
    assert client._session is target and not target.closed
    target.fail = None
    target.release.set()
    await client.close()
    assert target.closed and target.calls == 2 and client._session is None
    await sessions[0].close()


@pytest.mark.asyncio
async def test_queued_close_cannot_close_reopened_replacement(client, sessions):
    await client.__aenter__()
    original = sessions[0]
    target = InterruptedClose()
    client._session = target
    async def close_then_reopen():
        await client.close()
        await client.__aenter__()
    owner = asyncio.create_task(close_then_reopen())
    await target.started.wait()
    waiter = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    target.release.set()
    await owner
    replacement = client._session
    await waiter
    assert target.calls == 1
    assert client._session is replacement and not replacement.closed
    await client.close()
    await original.close()


@pytest.mark.asyncio
async def test_cancelled_close_waiter_does_not_cancel_owner(client, sessions):
    await client.__aenter__()
    target = InterruptedClose()
    client._session = target
    owner = asyncio.create_task(client.close())
    await target.started.wait()
    waiter = asyncio.create_task(client.close())
    await asyncio.sleep(0)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert not owner.done() and target.calls == 1
    target.release.set()
    await owner
    assert target.closed and client._session is None
    await sessions[0].close()


@pytest.mark.asyncio
@pytest.mark.parametrize("primary", [LookupError("application"), asyncio.CancelledError()])
async def test_client_exit_preserves_primary_despite_ordinary_cleanup_failure(client, sessions, primary):
    await client.__aenter__()
    target = InterruptedClose()
    target.release.set()
    target.fail = OSError("private cleanup")
    client._session = target
    with pytest.raises(type(primary)) as caught:
        try:
            raise primary
        except BaseException:
            await client.__aexit__(type(primary), primary, primary.__traceback__)
            raise
    assert caught.value is primary
    assert client._session is target
    target.fail = None
    await client.close()
    await sessions[0].close()


@pytest.mark.asyncio
async def test_cancellation_during_client_exit_wins_over_body_error(client, sessions):
    await client.__aenter__()
    target = InterruptedClose()
    client._session = target
    exiting = asyncio.create_task(client.__aexit__(LookupError, LookupError(), None))
    await target.started.wait()
    exiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await exiting
    assert client._session is target
    target.release.set()
    await client.close()
    await sessions[0].close()
