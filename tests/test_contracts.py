"""Surviving public operation and schema distribution consistency."""
import hashlib
import json
from pathlib import Path
from calder_markets import CalderClient
from calder_markets.preparation import _operations

ROOT = Path(__file__).parents[1]


def test_exact_existing_operations_and_flat_methods():
    names = {"agent_connection_check": "connection_check", "recovery": "recovery",
             "read": "read", "stop": "stop", "submit_timed": "submit_timed",
             "read_timed": "read_timed", "stop_timed": "stop_timed"}
    operations = _operations()
    assert len(operations) == 7
    for operation_id in operations:
        stem = operation_id.split("_v1_")[0]
        assert stem in names and callable(getattr(CalderClient, names[stem]))
    assert all("/v1/accounts/{account_id}/" in o["path"] for o in operations.values())


def test_contract_copies_and_all_references_match():
    assert (ROOT/"contracts/openapi.json").read_bytes() == (ROOT/"calder_markets/openapi.json").read_bytes()
    contract = json.loads((ROOT/"contracts/openapi.json").read_text())
    schemas = contract["components"]["schemas"]
    assert set(schemas) == {"LimitTWAPRequest", "TimedBody", "RecoveryBody", "ValidationError", "HTTPValidationError"}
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
    assert {t["name"] for t in tools} == {"read_mandate", "stop_mandate", "submit_timed", "read_timed", "stop_timed"}
    assert "executor_config" not in json.dumps(tools)
    assert manifest["operations"] == manifest["paths"] == 7
