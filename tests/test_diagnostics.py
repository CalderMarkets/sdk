"""Detached timing/status and cancellation, including real stalled decode."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import asyncio
from copy import deepcopy

import pytest

from calder_markets import (
    CalderClient, CalderClientError, CalderResponseError, CalderTimeoutError,
    ExecutionResult, RequestOptions, prepare_operation,
)
from conftest import Reply, loopback_service
from test_preparation import READ


def test_result_detaches_dependency_data_and_suppresses_payload_repr():
    source = {"private-field": ["private-value"]}
    result = ExecutionResult(source, 202, .5)
    source["private-field"].append("changed")
    assert result.data == {"private-field": ["private-value"]}
    assert "private" not in repr(result)
    assert result.status_code == 202 and result.elapsed_seconds == .5


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,status", [("success", 202), ("status", 429), ("json", 200), ("connect", None), ("timeout", None)])
async def test_success_and_failure_diagnostics_have_no_dependency_context(client, sessions, kind, status):
    async with client:
        session = sessions[0]
        original = session.request
        session.request = lambda method, url, *, json, allow_redirects, **kw: original(method, url, json=json, allow_redirects=allow_redirects)
        raw = ValueError("private-dependency-data")
        response = Reply(request_receipt("acct", "ordinary_order", "stable"), status=status or 200, error=raw if kind == "json" else None)
        session.replies.append(raw if kind == "connect" else TimeoutError("private-dependency-data") if kind == "timeout" else response)
        prepared = prepare_operation(READ, path_parameters={**{"account_id": "acct", "request_key": "stable"}, "task": "ordinary_order"})
        if kind == "success":
            result = await client.execute_with_info(prepared)
            assert result.data == request_receipt("acct", "ordinary_order", "stable") and result.status_code == status
            assert result.elapsed_seconds >= 0
        else:
            with pytest.raises(CalderClientError) as caught:
                await client.execute_with_info(prepared)
            error = caught.value
            assert error.status == status
            assert error.elapsed_seconds >= 0
            assert error.__cause__ is error.__context__ is None
            assert "private" not in repr(error.__dict__)
        assert len(session.sent) == 1
        if kind in ("success", "status", "json"):
            assert response.closed


@pytest.mark.asyncio
async def test_real_decode_timeout_is_one_send_closes_response_and_next_call_works():
    from aiohttp import web
    received = []
    async def handler(request):
        received.append(request.path)
        if len(received) == 1:
            response = web.StreamResponse(headers={"Content-Type": "application/json"})
            await response.prepare(request)
            await response.write(b'{"partial":')
            await asyncio.sleep(.1)
            return response
        return web.json_response(request_receipt("acct", "ordinary_order", "stable"))
    async with loopback_service(handler) as origin:
        async with CalderClient(origin, "synthetic", allow_loopback_http=True) as client:
            prepared = prepare_operation(READ, path_parameters={**{"account_id": "acct", "request_key": "stable"}, "task": "ordinary_order"})
            with pytest.raises(CalderTimeoutError) as caught:
                await client.execute(prepared, options=RequestOptions(.02))
            assert caught.value.status == 200 and caught.value.elapsed_seconds >= .01
            assert await client.execute(prepared) == receipt_for(prepared)
    assert received == ["/v4/accounts/acct/requests/ordinary_order/stable"] * 2


@pytest.mark.asyncio
async def test_cancellation_propagates_and_response_closes_without_replay(client, sessions):
    entered = asyncio.Event()
    class Pending(Reply):
        async def json(self):
            entered.set()
            await asyncio.Event().wait()
    async with client:
        session = sessions[0]
        original = session.request
        session.request = lambda method, url, *, json, allow_redirects, **kw: original(method, url, json=json, allow_redirects=allow_redirects)
        response = Pending()
        session.replies.append(response)
        prepared = prepare_operation(READ, path_parameters={**{"account_id": "acct", "request_key": "stable"}, "task": "ordinary_order"})
        task = asyncio.create_task(client.execute(prepared))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert response.closed and len(session.sent) == 1
