"""Observe actual destination, auth, body and send count at aiohttp boundary."""
import asyncio
from types import SimpleNamespace

import pytest

from calder_markets import (
    CalderClient, CalderClientError, CalderResponseError, CalderTimeoutError,
    CalderTransportError, CalderAuthenticationError, CalderPermissionError,
    CalderRateLimitError, CalderStatusError,
)
from calder_markets.transport import reject_redirect
from conftest import Reply
from examples.typed_configuration import timed_configuration


@pytest.mark.parametrize("endpoint", [
    "http://outside.invalid", "ftp://scoped.invalid", "https://user:secret@scoped.invalid",
    "https://scoped.invalid/base", "https://scoped.invalid?token=x",
    "https://scoped.invalid#fragment", "https:///missing", "//scoped.invalid",
])
def test_origin_restrictions(endpoint):
    with pytest.raises(ValueError):
        CalderClient(endpoint, "synthetic")


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "[::1]"])
def test_loopback_requires_explicit_opt_in(host):
    with pytest.raises(ValueError):
        CalderClient("http://" + host, "synthetic")
    assert CalderClient("http://" + host, "synthetic", allow_loopback_http=True)


@pytest.mark.parametrize("host", ["127.0.0.2", "localhost.example", "0.0.0.0", "outside.invalid"])
def test_loopback_flag_does_not_allow_other_http_origins(host):
    with pytest.raises(ValueError):
        CalderClient("http://" + host, "synthetic", allow_loopback_http=True)


@pytest.mark.parametrize("bearer", [None, "", 42, "line\rbreak", "line\nbreak"])
def test_explicit_bearer_validation(bearer):
    with pytest.raises(ValueError):
        CalderClient("https://scoped.invalid", bearer)


@pytest.mark.asyncio
async def test_session_has_protected_header_and_baseline_timeout(client, sessions, monkeypatch):
    monkeypatch.setenv("HTTPS_PROXY", "http://unrelated.invalid:8123")
    monkeypatch.setenv("CALDER_AGENT_KEY", "ignored-environment-value")
    async with client:
        session = sessions[0]
        assert session.headers == {"Authorization": "Bearer synthetic-bearer"}
        assert session.configuration["timeout"].total == 150
        assert session.configuration["trust_env"] is False
        traces = session.configuration["trace_configs"]
        assert len(traces) == 1
        assert list(traces[0].on_request_redirect) == [reject_redirect]
        session.replies.append(Reply())
        await client.read("acct", "ordinary_order", "request")
        sent = session.sent[0]
        assert sent.url == "https://scoped.invalid/v4/accounts/acct/requests/ordinary_order/request"
        assert sent.allow_redirects is False
        assert sent.headers == {"Authorization": "Bearer synthetic-bearer"}
        assert sent.body is None


@pytest.mark.asyncio
@pytest.mark.parametrize("status,error", [
    (301, CalderStatusError), (302, CalderStatusError), (307, CalderStatusError),
    (308, CalderStatusError), (400, CalderStatusError), (401, CalderAuthenticationError),
    (403, CalderPermissionError), (404, CalderStatusError), (409, CalderStatusError),
    (422, CalderStatusError), (429, CalderRateLimitError), (500, CalderStatusError),
    (503, CalderStatusError),
])
@pytest.mark.parametrize("write", [True, False])
async def test_status_is_one_send_without_reading_sensitive_body(client, sessions, status, error, write):
    async with client:
        session = sessions[0]
        response = Reply({"secret": "must-not-appear"}, status=status)
        session.replies.extend([response, Reply({"unexpected": "retry"})])
        with pytest.raises(error) as caught:
            if write:
                await client.submit_timed("acct", "stable-request", timed_configuration())
            else:
                await client.read("acct", "ordinary_order", "stable-request")
        assert isinstance(caught.value, CalderClientError)
        assert caught.value.status == status
        assert len(session.sent) == 1
        assert response.json_reads == 1
        assert response.exits == 1
        assert "secret" not in str(caught.value)
        assert "must-not-appear" not in repr(caught.value)
        assert len(session.replies) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("failure,error", [
    (asyncio.TimeoutError("bearer-private"), CalderTimeoutError),
    (OSError("bearer-private"), CalderTransportError),
    (ConnectionResetError("bearer-private"), CalderTransportError),
])
async def test_write_disconnect_or_timeout_never_replays(client, sessions, failure, error):
    async with client:
        session = sessions[0]
        session.replies.extend([failure, Reply({"unexpected": "replay"})])
        with pytest.raises(error) as caught:
            await client.submit_timed("acct", "original-key", timed_configuration())
        assert caught.value.status is None
        assert caught.value.__suppress_context__
        assert "bearer-private" not in repr(caught.value)
        assert len(session.sent) == 1
        assert session.sent[0].body["request_key"] == "original-key"
        assert len(session.replies) == 1


@pytest.mark.asyncio
async def test_invalid_json_on_success_is_one_send_and_preserves_status(client, sessions):
    async with client:
        reply = Reply(status=202, error=ValueError("private body"))
        sessions[0].replies.extend([reply, Reply()])
        with pytest.raises(CalderResponseError) as caught:
            await client.submit_timed("acct", "key", timed_configuration())
        assert caught.value.status == 202
        assert len(sessions[0].sent) == 1
        assert reply.json_reads == 1
        assert reply.closed
        assert "private body" not in str(caught.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("location", ["https://scoped.invalid/again", "https://foreign.invalid"])
async def test_ws_redirect_trace_closes_first_response_before_next_hop(location):
    response = Reply(status=307)
    params = SimpleNamespace(response=response, headers={"Location": location})
    with pytest.raises(CalderStatusError) as caught:
        await reject_redirect(None, None, params)
    assert caught.value.status == 307
    assert response.closed
    # The WS redirect trace closes immediately; it never parses the body.
    assert response.json_reads == 0


@pytest.mark.asyncio
async def test_json_read_timeout_is_transport_timeout_not_response_parse_error(client, sessions):
    async with client:
        response = Reply(error=asyncio.TimeoutError())
        sessions[0].replies.append(response)
        with pytest.raises(CalderTimeoutError):
            await client.read("acct", "ordinary_order", "request")
        assert len(sessions[0].sent) == 1
        assert response.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
async def test_actual_http_same_origin_redirect_never_sends_second_request(status):
    from aiohttp import web
    from conftest import loopback_service
    seen = []
    async def handler(request):
        seen.append((request.method, request.path))
        if request.path == "/redirected":
            return web.json_response({"unexpected": True})
        return web.Response(status=status, headers={"Location": "/redirected"})
    async with loopback_service(handler) as origin:
        async with CalderClient(origin, "synthetic", allow_loopback_http=True) as opened:
            with pytest.raises(CalderStatusError) as caught:
                await opened.submit_timed("acct", "original", timed_configuration())
            assert caught.value.status == status
    assert seen == [("POST", "/v4/accounts/acct/timed-orders")]


@pytest.mark.asyncio
async def test_actual_http_foreign_origin_redirect_does_not_forward_bearer():
    from aiohttp import web
    from conftest import loopback_service
    foreign_seen = []
    first_seen = []
    async def target(request):
        foreign_seen.append(dict(request.headers))
        return web.json_response({"unexpected": True})
    async with loopback_service(target) as foreign:
        async def redirect(request):
            first_seen.append(request.headers.get("Authorization"))
            return web.Response(status=307, headers={"Location": foreign + "/destination"})
        async with loopback_service(redirect) as origin:
            async with CalderClient(origin, "synthetic", allow_loopback_http=True) as opened:
                with pytest.raises(CalderStatusError):
                    await opened.read("acct", "ordinary_order", "original")
    assert first_seen == ["Bearer synthetic"]
    assert foreign_seen == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [429, 500, 503])
async def test_actual_server_status_has_one_write_and_no_body_exposure(status):
    from aiohttp import web
    from conftest import loopback_service
    payloads = []
    async def handler(request):
        payloads.append(await request.json())
        return web.Response(status=status, text="synthetic-sensitive-response")
    async with loopback_service(handler) as origin:
        async with CalderClient(origin, "synthetic", allow_loopback_http=True) as opened:
            with pytest.raises(CalderClientError) as caught:
                await opened.submit_timed("acct", "original", timed_configuration())
            assert caught.value.status == status
            assert "synthetic-sensitive-response" not in repr(caught.value)
    assert payloads == [{"request_key": "original", "configuration": timed_configuration()}]


@pytest.mark.asyncio
async def test_actual_invalid_json_is_not_replayed():
    from aiohttp import web
    from conftest import loopback_service
    seen = []
    async def handler(request):
        seen.append(await request.json())
        return web.Response(text="not-json-sensitive", content_type="application/json")
    async with loopback_service(handler) as origin:
        async with CalderClient(origin, "synthetic", allow_loopback_http=True) as opened:
            with pytest.raises(CalderResponseError) as caught:
                await opened.submit_timed("acct", "original", timed_configuration())
            assert caught.value.status == 200
            assert "not-json-sensitive" not in str(caught.value)
    assert len(seen) == 1
    assert seen[0]["request_key"] == "original"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["connect", "json", "timeout"])
async def test_http_raw_context_baseline_reproduction_then_safe_failure(kind):
    import hashlib
    import importlib.util
    import os
    from pathlib import Path
    from conftest import Session, Reply
    from calder_markets.transport import ScopedTransport
    variants = [("current", ScopedTransport)]
    baseline = os.environ.get("CALDER_BASELINE_HTTP")
    if baseline:
        path = Path(baseline)
        assert hashlib.sha256(path.read_bytes()).hexdigest() == '03ca8e19484e3073c1e42e3c41cb1bb25acac3933366343d995333dee4ed0c08'
        spec = importlib.util.spec_from_file_location("calder_markets._baseline_http", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        variants.insert(0, ("baseline", module.ScopedTransport))
    for label, transport in variants:
        session = Session(headers={"Authorization": "Bearer synthetic-private"})
        raw = TimeoutError("private-url") if kind == "timeout" else ValueError("private-body")
        session.replies.append(Reply(error=raw) if kind == "json" else raw)
        with pytest.raises(CalderClientError) as caught:
            await transport(session, "https://scoped.invalid").request("GET", "/retained")
        if label == "baseline":
            assert caught.value.__context__ is raw
            print("Baseline HTTP exception context reproduced", kind)
        else:
            assert caught.value.__context__ is caught.value.__cause__ is None
            assert "private" not in str(caught.value) + repr(caught.value.__dict__)
        assert len(session.sent) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("code,next_action", [("outcome_unknown", "read_same_original"), ("stop_outcome_unknown", "reconcile")])
async def test_only_validated_error_enums_are_retained_without_replay(client, sessions, code, next_action):
    body = {"error": {"code": code, "next_action": next_action, "message": "private-response-message", "correlation_id": "private-correlation"}}
    async with client:
        sessions[0].replies.append(Reply(body, status=409))
        with pytest.raises(CalderStatusError) as caught:
            await client.read("acct", "ordinary_order", "original")
        error = caught.value
        assert error.code == code and error.next_action == next_action
        assert "private-" not in repr(vars(error)) + str(error)
        assert len(sessions[0].sent) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [{"error": {"code": "arbitrary-private-code", "message": "private"}}, {"error": {"code": "outcome_unknown", "message": "private", "next_action": "resend"}}, {}])
async def test_malformed_error_body_keeps_status_only(client, sessions, body):
    async with client:
        sessions[0].replies.append(Reply(body, status=409))
        with pytest.raises(CalderStatusError) as caught:
            await client.read("acct", "ordinary_order", "original")
        assert caught.value.code is caught.value.next_action is None
        assert len(sessions[0].sent) == 1
