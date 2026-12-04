"""Independent expected routes, not URLs read back from SDK implementation."""
import pytest

from conftest import Reply


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["capture", "attach", "read", "stop"])
async def test_recovery_is_explicit_post_with_original_receipt(client, sessions, operation):
    receipt = "f59c8d78-d91e-4f13-91ae-e87f36adf136"
    async with client:
        sessions[0].replies.append(Reply())
        await client.recovery("acct", "original", operation, receipt)
        assert len(sessions[0].sent) == 1
        sent = sessions[0].sent[0]
        assert sent.method == "POST"
        assert sent.url == "https://scoped.invalid/v4/accounts/acct/original-orders/original/recovery/" + operation
        assert sent.body == {"receipt_id": receipt}


@pytest.mark.asyncio
@pytest.mark.parametrize("operation,receipt", [
    ("retry", "f59c8d78-d91e-4f13-91ae-e87f36adf136"),
    ("read", "F59C8D78-D91E-4F13-91AE-E87F36ADF136"),
    ("stop", "not-a-uuid"), ("attach", "f59c8d78d91e4f1391aee87f36adf136"),
])
async def test_recovery_never_repairs_or_replaces_invalid_identity(client, sessions, operation, receipt):
    async with client:
        with pytest.raises(ValueError):
            await client.recovery("acct", "original", operation, receipt)
        assert sessions[0].sent == []


@pytest.mark.asyncio
async def test_stop_and_connection_check_are_distinct_operations(client, sessions):
    async with client:
        session = sessions[0]
        session.replies.extend([Reply(), Reply()])
        await client.stop("acct", "ordinary_order", "request")
        await client.connection_check("acct")
        assert [(s.method, s.url, s.body) for s in session.sent] == [
            ("POST", "https://scoped.invalid/v4/accounts/acct/requests/ordinary_order/request/stop", None),
            ("GET", "https://scoped.invalid/v4/accounts/acct/connection", None),
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize("account,key", [
    ("a/b", "key"), ("acct", "a/b"), ("a" * 257, "key"), ("acct", "r" * 513),
])
@pytest.mark.parametrize("method,args_tail", [
    ("read", ()), ("read_timed", ()), ("stop_timed", ()),
])
async def test_invalid_route_identity_never_leaves_transport(client, sessions, account, key, method, args_tail):
    async with client:
        with pytest.raises(ValueError):
            await getattr(client, method)(account, "ordinary_order", key, *args_tail) if method == "read" else await getattr(client, method)(account, key, *args_tail)
        assert sessions[0].sent == []


@pytest.mark.asyncio
async def test_same_key_different_task_remains_distinct(client, sessions):
    from examples.typed_configuration import request_receipt
    async with client:
        for task in ("ordinary_order", "market_making", "timed"):
            sessions[0].replies.append(Reply(request_receipt("acct", task, "same-key")))
            result = await client.read("acct", task, "same-key")
            assert result["task"] == task and result["request_key"] == "same-key"
        assert len({s.url for s in sessions[0].sent}) == 3
        assert all(s.method == "GET" for s in sessions[0].sent)


@pytest.mark.asyncio
async def test_unsupported_task_selectors_never_send_or_probe(client, sessions):
    async with client:
        for task in ("", "guessed", "market_making", "timed"):
            if task != "timed":
                with pytest.raises(ValueError):
                    await client.stop("acct", task, "any-key")
            if task != "market_making":
                with pytest.raises(ValueError):
                    await client.stream("acct", task, "any-key")
        assert not sessions[0].sent and not sessions[0].sockets
