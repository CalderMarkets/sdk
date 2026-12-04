"""Selected v4 operation, schema and distribution consistency."""
import hashlib
import json
from pathlib import Path
from calder_markets import CalderClient
from calder_markets.preparation import _operations
ROOT = Path(__file__).parents[1]


def test_exact_existing_operations_and_flat_methods():
    assert set(_operations()) == {"check_connection", "start_timed", "read_request", "stop_request", "capture_recovery", "attach_recovery", "read_recovery", "stop_recovery"}
    assert all("/v4/accounts/{account_id}/" in o["path"] for o in _operations().values())
    for name in ("connection_check", "submit_timed", "read_timed", "stop_timed", "read", "stop", "recovery", "stream"):
        assert callable(getattr(CalderClient, name))


def test_contract_copies_and_all_references_match():
    assert (ROOT/"contracts/openapi.json").read_bytes() == (ROOT/"calder_markets/openapi.json").read_bytes()
    assert (ROOT/"contracts/stream.json").read_bytes() == (ROOT/"calder_markets/stream.json").read_bytes()
    contract = json.loads((ROOT/"contracts/openapi.json").read_text())
    schemas = contract["components"]["schemas"]
    assert {"PolicyTimed", "TimedBody", "RecoveryBody", "ErrorResponse", "ConnectionResponse"} <= set(schemas)
    def walk(value):
        if isinstance(value, dict):
            if "$ref" in value:
                assert value["$ref"].startswith("#/components/schemas/")
                assert value["$ref"].split("/")[-1] in schemas
            for child in value.values(): walk(child)
        elif isinstance(value, list):
            for child in value: walk(child)
    walk(contract)


def test_catalogue_hashes_and_safe_tool_subset():
    manifest = json.loads((ROOT/"contracts/catalog-manifest.json").read_text())
    for name, expected in manifest["files"].items():
        assert hashlib.sha256((ROOT/"contracts"/name).read_bytes()).hexdigest() == expected
    tools = json.loads((ROOT/"contracts/mcp-tools.json").read_text())["tools"]
    assert {t["name"] for t in tools} == {"start_timed_order", "read_request", "stop_request"}
    assert "executor_config" not in json.dumps(tools)
    assert manifest["operations"] == manifest["paths"] == 8
