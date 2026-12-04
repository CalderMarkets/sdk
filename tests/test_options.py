"""Per-call options cannot mutate session defaults or permit credential inputs."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt
import asyncio
from dataclasses import FrozenInstanceError

import pytest

from calder_markets import RequestOptions, prepare_operation
from conftest import Reply
from test_preparation import READ


@pytest.mark.parametrize("timeout", [True, False, 0, -1, float("inf"), float("nan"), "1", None])
def test_invalid_request_budget(timeout):
    with pytest.raises(ValueError):
        RequestOptions(timeout)


def test_options_are_frozen_and_narrow():
    options = RequestOptions()
    assert options.timeout == 150.0
    with pytest.raises(FrozenInstanceError):
        options.timeout = 1
    with pytest.raises(TypeError):
        RequestOptions(headers={"Authorization": "ignored"})


@pytest.mark.asyncio
async def test_concurrent_call_timeouts_are_independent_and_direct_call_stays_default(client, sessions):
    async with client:
        session = sessions[0]
        original = session.request
        budgets = []
        def request(method, url, *, json, allow_redirects, **kwargs):
            budgets.append(kwargs.get("timeout"))
            return original(method, url, json=json, allow_redirects=allow_redirects)
        session.request = request
        session.replies.extend([Reply(), Reply(), Reply()])
        prepared = prepare_operation(READ, path_parameters={**{"account_id": "acct", "request_key": "original"}, "task": "ordinary_order"})
        await asyncio.gather(client.execute(prepared, options=RequestOptions(.1)),
                             client.execute(prepared, options=RequestOptions(3)))
        await client.read("acct", "ordinary_order", "original")
        assert [b.total if b is not None else None for b in budgets] == [.1, 3, None]
        assert session.configuration["timeout"].total == 150
        assert len(session.sent) == 3


@pytest.mark.parametrize("limit", [True, False, 0, -1, 2**31, 1.0, "1"])
def test_invalid_response_byte_limit(limit):
    with pytest.raises(ValueError):
        RequestOptions(max_response_bytes=limit)


def test_response_limit_default_and_explicit_boundary():
    assert RequestOptions().max_response_bytes is None
    assert RequestOptions(max_response_bytes=1).max_response_bytes == 1
    assert RequestOptions(max_response_bytes=2**31-1).max_response_bytes == 2**31-1
