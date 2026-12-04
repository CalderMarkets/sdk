"""CLI contracts, subprocess output, offline behavior and installed connections."""
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pytest

from calder_markets import cli, CalderSyncClient, prepare_operation
from test_preparation import READ
STATE = "check_connection"


def invoke(monkeypatch, arguments, value=""):
    output, error = io.StringIO(), io.StringIO()
    with monkeypatch.context() as capture:
        capture.setattr(sys, "stdin", io.StringIO(value))
        capture.setattr(sys, "stdout", output)
        capture.setattr(sys, "stderr", error)
        status = cli.main(arguments)
    return status, output.getvalue(), error.getvalue()


def test_offline_commands_do_not_read_environment_or_construct_client(monkeypatch):
    class Unreadable(dict):
        def get(self, key, *args):
            if key in ("CALDER_ENDPOINT", "CALDER_BEARER_TOKEN"):
                raise AssertionError("offline credential environment access")
            return super().get(key, *args)
    monkeypatch.setattr(os, "environ", Unreadable())
    monkeypatch.setattr(cli, "CalderSyncClient", lambda *a, **kw: pytest.fail("offline client construction"))
    status, out, err = invoke(monkeypatch, ["validate", "--schema", "RecoveryBody", "--input", "-"], '{"receipt_id":"00000000-0000-0000-0000-000000000001"}')
    assert status == 0 and json.loads(out) == {"valid": True} and not err
    envelope = {"path_parameters": {"account_id": "acct", "task": "ordinary_order", "request_key": "original"}}
    status, out, err = invoke(monkeypatch, ["prepare", "--operation", READ, "--input", "-"], json.dumps(envelope))
    assert status == 0 and json.loads(out)["path"] == "/v4/accounts/acct/requests/ordinary_order/original" and not err


@pytest.mark.parametrize("arguments,value", [
    (["prepare", "--operation", READ, "--input", "-"], '{"path_parameters":{},"headers":{"secret":"value"}}'),
    (["prepare", "--operation", READ, "--input", "-"], '{"path_parameters":[],"body":null}'),
    (["validate", "--schema", "RecoveryBody", "--input", "-"], 'not-json-sensitive'),
    (["validate", "--schema", "RecoveryBody", "--input", "-"], '{"receipt_id":NaN}'),
    (["read", "--operation", READ, "--account-id", "acct", "--request-key", "original", "--task", "ordinary_order", "--offset", "0"], ''),
    (["read", "--operation", STATE, "--account-id", "acct", "--request-key", "unused", "--task", "ordinary_order"], ''),
    (["read", "--operation", READ, "--account-id", "acct"], ''),
    (["read", "--operation", "submit_v1_mandates_post", "--account-id", "acct"], ''),
    (["watch", "--account-id", "acct", "--request-key", "original", "--task", "ordinary_order", "--timeout", "1"], ''),
    (["read", "--operation", STATE, "--account-id", "acct", "--timeout", "nan"], ''),
    (["read", "--operation", STATE, "--account-id", "acct", "--token", "secret-value"], ''),
])
def test_input_usage_and_unused_arguments_are_safe_json_failures(monkeypatch, arguments, value):
    monkeypatch.setattr(cli, "CalderSyncClient", lambda *a, **kw: pytest.fail("invalid command must not open client"))
    status, out, err = invoke(monkeypatch, arguments, value)
    assert status == 2 and not out
    assert json.loads(err)["error"]["code"] == "input"
    assert "secret" not in err and "sensitive" not in err and "Traceback" not in err


def test_structural_issue_paths_do_not_echo_arbitrary_keys(monkeypatch):
    status, out, err = invoke(monkeypatch, ["validate", "--schema", "RecoveryBody", "--input", "-"], '{"receipt_id":"00000000-0000-0000-0000-000000000001","private-key":"secret"}')
    issue, = json.loads(err)["error"]["issues"]
    assert issue == {"path": ["*"], "code": "additional_property"}
    assert status == 2 and not out and "private" not in err and "secret" not in err


def test_exact_cli_read_allowlist_matches_account_bound_public_contract():
    from calder_markets.preparation import _operations
    operations = _operations()
    assert len(cli._READ_OPERATIONS) == 2
    assert all(operations[k]["method"] == "GET" and "/accounts/{account_id}/" in operations[k]["path"] for k in cli._READ_OPERATIONS)
    assert {k for k, v in operations.items() if v["method"] == "GET"} == cli._READ_OPERATIONS


def test_cli_read_dispatch_once_and_does_not_relax_http(monkeypatch):
    monkeypatch.setenv("CALDER_ENDPOINT", "https://scoped.invalid")
    monkeypatch.setenv("CALDER_BEARER_TOKEN", "synthetic-cli")
    calls = []
    class ReadClient:
        def __init__(self, endpoint, bearer):
            calls.append((endpoint, bearer))
        def __enter__(self):
            return self
        def __exit__(self, *args):
            calls.append("closed")
        def execute(self, prepared, *, options):
            calls.append((prepared.render(), options.timeout))
            return __import__("examples.typed_configuration", fromlist=["request_receipt"]).request_receipt("acct", "ordinary_order", "original")
    monkeypatch.setattr(cli, "CalderSyncClient", ReadClient)
    status, out, err = invoke(monkeypatch, ["read", "--operation", READ, "--account-id", "acct", "--request-key", "original", "--task", "ordinary_order"])
    assert status == 0 and json.loads(out) == __import__("examples.typed_configuration", fromlist=["request_receipt"]).request_receipt("acct", "ordinary_order", "original") and not err
    assert len(calls) == 3 and calls[-1] == "closed" and calls[1][1] == 150
    monkeypatch.setattr(cli, "CalderSyncClient", CalderSyncClient)
    monkeypatch.setenv("CALDER_ENDPOINT", "http://127.0.0.1:1")
    status, out, err = invoke(monkeypatch, ["read", "--operation", STATE, "--account-id", "acct"])
    assert status == 2 and not out and "synthetic-cli" not in err


@pytest.mark.parametrize("failure,expected", [(KeyboardInterrupt, 130), (BrokenPipeError, 0)])
def test_watch_output_failure_stops_pull_and_closes_before_return(monkeypatch, failure, expected):
    monkeypatch.setenv("CALDER_ENDPOINT", "https://scoped.invalid")
    monkeypatch.setenv("CALDER_BEARER_TOKEN", "synthetic")
    events = []
    class WatchClient:
        def __init__(self, *args):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            events.append("closed")
        def consume_request_snapshots(self, account_id, task, request_key, callback, **kwargs):
            events.append("first-pull")
            raise failure()
    monkeypatch.setattr(cli, "CalderSyncClient", WatchClient)
    status, out, err = invoke(monkeypatch, ["watch", "--account-id", "acct", "--request-key", "original", "--task", "ordinary_order", "--max-snapshots", "3", "--timeout", "1"])
    assert status == expected and not out and not err and events == ["first-pull", "closed"]


def test_module_subprocess_offline_and_invalid_commands(tmp_path):
    source = tmp_path / "input.json"
    source.write_text('{"receipt_id":"00000000-0000-0000-0000-000000000001"}', encoding="utf-8")
    environment = os.environ.copy()
    environment.pop("CALDER_ENDPOINT", None)
    environment.pop("CALDER_BEARER_TOKEN", None)
    good = subprocess.run([sys.executable, "-m", "calder_markets.cli", "validate", "--schema", "RecoveryBody", "--input", str(source)],
                          capture_output=True, text=True, env=environment, timeout=10)
    assert good.returncode == 0 and json.loads(good.stdout) == {"valid": True} and not good.stderr
    bad = subprocess.run([sys.executable, "-m", "calder_markets.cli", "read", "--operation", "submit_v1_mandates_post", "--account-id", "acct"],
                         capture_output=True, text=True, env=environment, timeout=10)
    assert bad.returncode == 2 and not bad.stdout and json.loads(bad.stderr)["error"]["code"] == "input"
