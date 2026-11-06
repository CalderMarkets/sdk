"""Frozen timed terms, exact recognized identities and inert rejected inputs."""
from dataclasses import FrozenInstanceError
import json
import pytest
from calder_markets import OMITTED, Omitted, PreparedOperation, prepare_operation
from calder_markets.preparation import _execution_parts, _operations
from examples.typed_configuration import timed_configuration
from conftest import Reply

READ = "read_v1_accounts__account_id__requests__request_key__get"
TIMED = "submit_timed_v1_accounts__account_id__timed_execution_post"
TIMED_READ = "read_timed_v1_accounts__account_id__timed_execution__request_key__get"
RECOVERY = "recovery_v1_accounts__account_id__requests__request_key__recovery__operation__post"


def test_omitted_is_not_null_and_bodyless_read_stays_bodyless():
    assert Omitted() is OMITTED
    prepared = prepare_operation(READ, path_parameters={"account_id":"acct", "request_key":"stable"})
    assert "body" not in prepared.render()
    with pytest.raises(ValueError):
        prepare_operation(READ, path_parameters={"account_id":"acct", "request_key":"stable"}, body=None)
    with pytest.raises(ValueError):
        prepare_operation(TIMED, path_parameters={"account_id":"acct"})


def test_detached_immutable_inputs_and_render_no_origin_headers_auth():
    config = timed_configuration()
    config["amount"] = "0.100000000000000001"
    body = {"request_key":"stable", "config":config}
    prepared = prepare_operation(TIMED, path_parameters={"account_id":"acct"}, body=body)
    config["amount"] = "999"
    rendered = prepared.render()
    rendered["body"]["config"]["amount"] = "changed"
    assert prepared.render()["body"]["config"]["amount"] == "0.100000000000000001"
    assert set(prepared.render()) == {"operation_id", "method", "path", "query_parameters", "body"}
    assert "amount" not in repr(prepared) and "stable" not in repr(prepared)
    with pytest.raises((FrozenInstanceError, TypeError, AttributeError)):
        prepared.operation_id = "changed"
    with pytest.raises(TypeError):
        PreparedOperation()


@pytest.mark.parametrize("paths", [{"account_id":"../private", "request_key":"x"},
    {"account_id":"acct"}, {"account_id":"acct", "request_key":"x", "extra":"x"}])
def test_unsafe_or_inexact_identities_fail(paths):
    with pytest.raises(ValueError):
        prepare_operation(READ, path_parameters=paths)


def test_forged_render_or_private_envelope_is_revalidated():
    prepared = prepare_operation(READ, path_parameters={"account_id":"acct", "request_key":"stable"})
    with pytest.raises(TypeError):
        _execution_parts(prepared.render())
    forged = json.loads(prepared._payload)
    forged["query_parameters"]["unsupported"] = 1
    object.__setattr__(prepared, "_payload", json.dumps(forged).encode())
    with pytest.raises(ValueError):
        _execution_parts(prepared)


@pytest.mark.parametrize("operation,receipt", [("retry", "00000000-0000-0000-0000-000000000001"),
    ("read", "00000000000000000000000000000001"), ("read", "invalid")])
def test_recovery_keeps_original_operation_and_canonical_uuid_guards(operation, receipt):
    with pytest.raises(ValueError):
        prepare_operation(RECOVERY, path_parameters={"account_id":"acct", "request_key":"original", "operation":operation}, body={"receipt_id":receipt})


@pytest.mark.asyncio
async def test_timed_flat_and_prepared_have_exact_equal_wire_and_original_read(client, sessions):
    config = timed_configuration()
    config["price"] = "000100.000000000000001"
    prepared = prepare_operation(TIMED, path_parameters={"account_id":"acct"}, body={"request_key":"original", "config":config})
    async with client:
        sessions[0].replies.extend([Reply(), Reply(), Reply({"request_key":"original"})])
        await client.submit_timed("acct", "original", config)
        await client.execute(prepared)
        assert await client.read_timed("acct", "original") == {"request_key":"original"}
        first, second, read = sessions[0].sent
        assert (first.method, first.url, first.body) == (second.method, second.url, second.body)
        assert first.body == {"request_key":"original", "config":config}
        assert read.method == "GET" and read.url.endswith("/timed-execution/original")


@pytest.mark.asyncio
async def test_unsupported_authoring_never_sends(client, sessions):
    async with client:
        for operation in ("submit_v1_mandates_post", "submit_grid_portfolio", "submit_hedge_controller_v1_accounts__account_id__hedge_controllers_post"):
            with pytest.raises(ValueError):
                prepare_operation(operation, path_parameters={"account_id":"acct"}, body={})
        for name in ("submit", "submit_grid", "submit_volatility_grid", "submit_entry_ladder", "read_portfolio_report"):
            assert not hasattr(client, name)
        assert not sessions[0].sent
