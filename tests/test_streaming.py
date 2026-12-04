"""Text-only retained observation, explicit closure and zero reconnects."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import json
import asyncio
from types import SimpleNamespace

import aiohttp
import pytest

from calder_markets import CalderStreamError, CalderTransportError, CalderTimeoutError
from calder_markets.streaming import RequestStream
from conftest import Reply, StreamConnection, text_frame


@pytest.mark.asyncio
@pytest.mark.parametrize("quantity", ["0.0100", "0001.230000"])
async def test_text_receipt_preserves_financial_strings_and_null(quantity):
    expected = stream_receipt("acct", "ordinary_order", "original", quantity=quantity)
    connection = StreamConnection([text_frame(json.dumps(expected))])
    stream = RequestStream(connection, account_id="acct", task="ordinary_order", request_key="original")
    assert await stream.receive() == expected
    assert not stream.closed
    await stream.close()
    assert connection.close_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("data", ["{broken", "", "private raw body", b"not-json"])
async def test_malformed_json_terminates_without_echo(data):
    connection = StreamConnection([text_frame(data)])
    stream = RequestStream(connection)
    with pytest.raises(CalderStreamError) as caught:
        await stream.receive()
    assert isinstance(caught.value, ConnectionError)
    assert str(caught.value) == "Calder request failed"
    assert connection.close_count == 1
    assert connection.receive_count == 1
    with pytest.raises(CalderStreamError):
        await stream.receive()
    assert connection.receive_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", [
    aiohttp.WSMsgType.BINARY, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED,
    aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSING,
])
async def test_nontext_frame_closes_stream(kind):
    connection = StreamConnection([SimpleNamespace(type=kind, data="private bytes")])
    stream = RequestStream(connection)
    with pytest.raises(CalderStreamError):
        await stream.receive()
    assert stream.closed
    assert connection.close_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [TimeoutError("secret"), OSError("secret")])
async def test_receive_failure_has_safe_error_and_closes(error):
    connection = StreamConnection([error])
    stream = RequestStream(connection)
    with pytest.raises(CalderStreamError) as caught:
        await stream.receive()
    assert "secret" not in repr(caught.value)
    assert caught.value.__suppress_context__
    assert connection.close_count == 1


@pytest.mark.asyncio
async def test_receive_cancellation_closes_and_propagates():
    connection = StreamConnection([asyncio.CancelledError()])
    stream = RequestStream(connection)
    with pytest.raises(asyncio.CancelledError):
        await stream.receive()
    assert stream.closed
    assert connection.close_count == 1


@pytest.mark.asyncio
async def test_close_twice_is_one_close_and_no_receive():
    connection = StreamConnection()
    stream = RequestStream(connection)
    await stream.close()
    await stream.close()
    assert connection.close_count == 1
    with pytest.raises(CalderStreamError):
        await stream.__aenter__()
    with pytest.raises(CalderStreamError):
        await stream.receive()
    assert connection.receive_count == 0


@pytest.mark.asyncio
async def test_stream_context_closes_on_application_exception():
    connection = StreamConnection()
    with pytest.raises(LookupError):
        async with RequestStream(connection):
            raise LookupError("application parsing failed")
    assert connection.close_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("failure,error", [
    (OSError("private transport text"), CalderTransportError),
    (asyncio.TimeoutError(), CalderTimeoutError),
])
async def test_connect_failure_does_not_reconnect_or_issue_http(client, sessions, failure, error):
    sensitive = "synthetic-sensitive-bearer-and-body"
    for field in ("request", "response", "body", "headers", "url", "bearer"):
        setattr(failure, field, sensitive)
    async with client:
        sessions[0].connections.extend([failure, StreamConnection()])
        with pytest.raises(error) as caught:
            await client.stream("acct", "ordinary_order", "original")
        assert caught.value is not failure
        assert caught.value.__context__ is None and caught.value.__cause__ is None
        assert not any(hasattr(caught.value, field) for field in (
            "request", "response", "body", "headers", "url", "bearer",
        ))
        assert sensitive not in repr(caught.value)
        assert len(sessions[0].sockets) == 1
        assert sessions[0].sent == []
        assert len(sessions[0].connections) == 1


@pytest.mark.asyncio
async def test_read_then_closed_stream_never_stops_request(client, sessions):
    async with client:
        session = sessions[0]
        session.replies.append(Reply())
        connection = StreamConnection()
        session.connections.append(connection)
        await client.read("acct", "ordinary_order", "original")
        stream = await client.stream("acct", "ordinary_order", "original")
        with pytest.raises(CalderStreamError):
            await stream.receive()
        assert len(session.sent) == 1
        assert session.sent[0].method == "GET"
        assert len(session.sockets) == 1
        assert connection.close_count == 1


@pytest.mark.asyncio
async def test_loopback_stream_keeps_ws_scheme_and_one_mib(sessions):
    from calder_markets import CalderClient
    async with CalderClient("http://127.0.0.1:8765", "synthetic", allow_loopback_http=True) as client:
        connection = StreamConnection()
        sessions[0].connections.append(connection)
        stream = await client.stream("acct", "ordinary_order", "original")
        assert sessions[0].sockets == [(
            "ws://127.0.0.1:8765/v4/accounts/acct/requests/ordinary_order/original/stream",
            1048576, {"Authorization": "Bearer synthetic"},
        )]
        await stream.close()


@pytest.mark.asyncio
async def test_actual_websocket_auth_retained_read_frames_and_close():
    from aiohttp import web
    from calder_markets import CalderClient
    from conftest import loopback_service
    received = []
    closed = asyncio.Event()
    async def handler(request):
        received.append((request.method, request.path, request.headers.get("Authorization")))
        if not request.path.endswith("/stream"):
            return web.json_response(request_receipt("acct", "ordinary_order", "original"))
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        await socket.send_str(json.dumps(stream_receipt("acct", "ordinary_order", "original", quantity="0.1000")))
        async for _ in socket:
            raise AssertionError("Read-only client must not send application frames")
        closed.set()
        return socket
    async with loopback_service(handler) as origin:
        async with CalderClient(origin, "synthetic", allow_loopback_http=True) as opened:
            assert await opened.read("acct", "ordinary_order", "original") == request_receipt("acct", "ordinary_order", "original")
            async with await opened.stream("acct", "ordinary_order", "original") as stream:
                assert await stream.receive() == stream_receipt("acct", "ordinary_order", "original", quantity="0.1000")
            await asyncio.wait_for(closed.wait(), 2)
    assert received == [
        ("GET", "/v4/accounts/acct/requests/ordinary_order/original", "Bearer synthetic"),
        ("GET", "/v4/accounts/acct/requests/ordinary_order/original/stream", "Bearer synthetic"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("foreign_origin", [True, False])
async def test_actual_websocket_redirect_never_forwards_or_reconnects(foreign_origin):
    from aiohttp import web
    from calder_markets import CalderClient, CalderStatusError
    from conftest import loopback_service
    seen = []
    foreign_seen = []
    async def target(request):
        foreign_seen.append(request.headers.get("Authorization"))
        return web.Response(status=400)
    async with loopback_service(target) as foreign:
        async def handler(request):
            seen.append(request.path)
            destination = foreign + "/unexpected" if foreign_origin else "/unexpected"
            return web.Response(status=302, headers={"Location": destination})
        async with loopback_service(handler) as origin:
            async with CalderClient(origin, "synthetic", allow_loopback_http=True) as opened:
                with pytest.raises(CalderStatusError) as caught:
                    await opened.stream("acct", "ordinary_order", "original")
                assert caught.value.status == 302
    assert seen == ["/v4/accounts/acct/requests/ordinary_order/original/stream"]
    assert foreign_seen == []


@pytest.mark.asyncio
async def test_actual_oversize_text_frame_terminates_without_reconnect():
    from aiohttp import web
    from calder_markets import CalderClient
    from conftest import loopback_service
    opened_paths = []
    async def handler(request):
        opened_paths.append(request.path)
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        await socket.send_str('"' + "x" * (2**20) + '"')
        async for _ in socket:
            pass
        return socket
    async with loopback_service(handler) as origin:
        async with CalderClient(origin, "synthetic", allow_loopback_http=True) as opened:
            stream = await opened.stream("acct", "ordinary_order", "original")
            with pytest.raises(CalderStreamError):
                await asyncio.wait_for(stream.receive(), 2)
            assert stream.closed
    assert opened_paths == ["/v4/accounts/acct/requests/ordinary_order/original/stream"]


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [True, False])
async def test_interrupted_stream_cleanup_can_be_explicitly_reclosed(cancel):
    from test_client import InterruptedClose
    connection = InterruptedClose()
    stream = RequestStream(connection)
    closing = asyncio.create_task(stream.close())
    await connection.started.wait()
    assert stream.closed
    with pytest.raises(CalderStreamError):
        await stream.__aenter__()
    if cancel:
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing
    else:
        connection.fail = OSError("private cleanup")
        connection.release.set()
        with pytest.raises(CalderStreamError):
            await closing
    assert not stream._cleanup_complete
    connection.fail = None
    connection.release.set()
    await asyncio.gather(stream.close(), stream.close())
    assert connection.calls == 2 and stream._cleanup_complete


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [asyncio.CancelledError(), OSError("receive secret")])
async def test_receive_primary_survives_failed_cleanup(failure):
    class FailingClose(StreamConnection):
        async def close(self):
            self.close_count += 1
            raise OSError("cleanup secret")
    connection = FailingClose([failure])
    stream = RequestStream(connection)
    expected = asyncio.CancelledError if isinstance(failure, asyncio.CancelledError) else CalderStreamError
    with pytest.raises(expected) as caught:
        await stream.receive()
    assert "secret" not in str(caught.value)
    if expected is CalderStreamError:
        assert caught.value.__context__ is None
    assert not stream._cleanup_complete
    # Explicitly return ownership to a successful dependency close.
    connection.close = lambda: StreamConnection.close(connection)
    await stream.close()
    assert connection.closed


@pytest.mark.asyncio
async def test_inflight_receive_never_returns_frame_after_close_requested():
    entered = asyncio.Event()
    release = asyncio.Event()
    class PendingReceive(StreamConnection):
        async def receive(self):
            entered.set()
            await release.wait()
            return text_frame('{"late":"must not escape"}')
    connection = PendingReceive()
    stream = RequestStream(connection)
    receiving = asyncio.create_task(stream.receive())
    await entered.wait()
    await stream.close()
    release.set()
    with pytest.raises(CalderStreamError):
        await receiving
    assert connection.close_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("primary", [None, LookupError("body"), asyncio.CancelledError()])
async def test_stream_exit_ordinary_failure_precedence(primary):
    from test_client import InterruptedClose
    connection = InterruptedClose()
    connection.release.set()
    connection.fail = OSError("private cleanup")
    stream = RequestStream(connection)
    if primary is None:
        with pytest.raises(CalderStreamError):
            await stream.__aexit__(None, None, None)
    else:
        with pytest.raises(type(primary)) as caught:
            try:
                raise primary
            except BaseException:
                await stream.__aexit__(type(primary), primary, primary.__traceback__)
                raise
        assert caught.value is primary
    assert not stream._cleanup_complete
    connection.fail = None
    await stream.close()


@pytest.mark.asyncio
async def test_actual_aiohttp_receive_cancellation_then_explicit_reclose():
    from aiohttp import web
    from calder_markets import CalderClient
    from conftest import loopback_service
    connected = asyncio.Event()
    departed = asyncio.Event()
    async def handler(request):
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        connected.set()
        async for _ in socket:
            raise AssertionError("No application writes")
        departed.set()
        return socket
    async with loopback_service(handler) as origin:
        opened = CalderClient(origin, "synthetic", allow_loopback_http=True)
        await opened.__aenter__()
        session = opened._session
        stream = await opened.stream("acct", "ordinary_order", "original")
        await connected.wait()
        receiving = asyncio.create_task(stream.receive())
        await asyncio.sleep(0)
        receiving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await receiving
        await stream.close()
        await opened.close()
        await opened.close()
        await asyncio.wait_for(departed.wait(), 2)
        assert session.closed and stream._connection.closed
        print("Receive cancellation and explicit close checks passed")


@pytest.mark.asyncio
@pytest.mark.parametrize("status,category", [(401, "authentication"), (403, "permission"), (429, "rate_limit"), (500, "status")])
async def test_actual_rejected_handshake_baseline_then_safe_status(status, category, tmp_path):
    import hashlib
    import importlib.util
    import json
    import os
    from pathlib import Path
    import traceback
    from aiohttp import web
    from calder_markets.transport import ScopedTransport, open_session
    from conftest import loopback_service
    # CI supplies exact old bytes, not a reconstructed imitation of the defect.
    variants = []
    if os.environ.get("CALDER_BASELINE_TRANSPORT"):
        baseline_path = Path(os.environ["CALDER_BASELINE_TRANSPORT"])
        assert hashlib.sha256(baseline_path.read_bytes()).hexdigest() == "1baea4bac97e92c94c5a0b6084a0a403312c40620e0e58458fc59573c6e1c7d1"
        spec = importlib.util.spec_from_file_location("calder_markets._baseline_transport", baseline_path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        variants.append(("baseline", module.ScopedTransport))
    variants.append(("candidate", ScopedTransport))
    canary = "SYNTHETIC-HANDSHAKE-PRIVATE-CANARY"
    received = []
    async def handler(request):
        received.append((request.method, request.path))
        return web.Response(status=status, text=canary, headers={"X-Sensitive-Example": canary})
    observations = []
    async with loopback_service(handler) as origin:
        for label, transport in variants:
            async with open_session(canary) as session:
                from calder_markets import CalderClientError
                with pytest.raises(CalderClientError) as caught:
                    await transport(session, origin).connect_stream("/v4/accounts/acct/requests/ordinary_order/original/stream")
                error = caught.value
                if label == "baseline":
                    assert type(error) is CalderTransportError and error.status is None
                    assert type(error.__context__) is aiohttp.WSServerHandshakeError
                    assert error.__context__.status == status
                else:
                    assert error.status == status and error.category == category
                    assert error.__context__ is None and error.__cause__ is None
                    public = repr(vars(error)) + str(error) + repr(error) + "".join(traceback.format_exception_only(error))
                    assert canary not in public and "request_info" not in public
                    # A formatted traceback with locals disabled cannot expose dependency context.
                    trace = "".join(traceback.format_exception(error))
                    assert canary not in trace and "WSServerHandshakeError" not in trace
                observations.append({"source": label, "class": type(error).__name__, "status": error.status,
                                     "dependency_status": status, "attempts": 1})
    assert received == [("GET", "/v4/accounts/acct/requests/ordinary_order/original/stream")] * len(variants)
    artifact = Path(os.environ.get("CALDER_ARTIFACT_DIR", tmp_path)) / f"handshake-{status}.json"
    artifact.write_text(json.dumps(observations, indent=2))


@pytest.mark.asyncio
async def test_actual_aiohttp_close_cancellation_reports_real_dependency_state():
    from aiohttp import web
    from calder_markets import CalderClient
    from conftest import loopback_service
    close_received = asyncio.Event()
    release_server = asyncio.Event()
    departed = asyncio.Event()
    async def handler(request):
        socket = web.WebSocketResponse(autoclose=False)
        await socket.prepare(request)
        message = await socket.receive()
        assert message.type == aiohttp.WSMsgType.CLOSE
        close_received.set()
        await release_server.wait()
        await socket.close()
        departed.set()
        return socket
    async with loopback_service(handler) as origin:
        async with CalderClient(origin, "synthetic", allow_loopback_http=True) as opened:
            stream = await opened.stream("acct", "ordinary_order", "original")
            closing = asyncio.create_task(stream.close())
            try:
                await asyncio.wait_for(close_received.wait(), 2)
                closing.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await closing
                assert not stream._cleanup_complete
                # aiohttp marks its socket closed before waiting for peer close.
                assert stream._connection.closed
                await stream.close()
                assert stream._cleanup_complete
            finally:
                release_server.set()
                if not closing.done():
                    closing.cancel()
                    await asyncio.gather(closing, return_exceptions=True)
            await asyncio.wait_for(departed.wait(), 2)
    print("Close cancellation and repeated close checks passed")
