"""Full admission before credentials and safe finite JSONL CLI facts."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import io
import json
import os
from types import SimpleNamespace
import pytest
from calder_markets import cli, CalderClientError
from calder_markets.testing import HttpStep, scripted_sync_client
from examples.collect_originals import original_reads


def manifest(operations):
    return {"version": 1, "reads": [{"operation_id": op.operation_id,
            "path_parameters": {"account_id": "example-account", **({"task": op.render()["path"].split("/")[5], "request_key": op.render()["path"].split("/")[6]} if op.operation_id == "read_request" else {})}} for op in operations]}


def ingress(monkeypatch, value):
    raw = value if isinstance(value, bytes) else json.dumps(value).encode()
    monkeypatch.setattr(cli.sys, "stdin", io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8"))


def flags(command="collect"):
    values = [command, "--input", "-", "--concurrency", "1", "--timeout", "1",
              "--request-timeout", "0.1", "--max-response-bytes", "4096"]
    return values + (["--interval", "0.001", "--max-samples", "3"] if command == "follow" else [])


def offline_guards(monkeypatch):
    class Forbidden:
        def get(self, *_):
            raise AssertionError("Credential access before preflight")
    monkeypatch.setattr(cli, "os", SimpleNamespace(environ=Forbidden(), write=cli.os.write))
    monkeypatch.setattr(cli, "CalderSyncClient", lambda *_: pytest.fail("Client allocation before admission"))


def test_offline_guards_keep_process_environment_and_restore_cli(monkeypatch):
    original_os = cli.os
    original_environ = os.environ
    original_colors = os.environ.get("PY_COLORS")
    original_client = cli.CalderSyncClient
    with monkeypatch.context() as isolated:
        offline_guards(isolated)
        assert cli.os is not original_os
        assert os.environ is original_environ
        assert os.environ.get("PY_COLORS") == original_colors
        assert cli.os.write is original_os.write
        with pytest.raises(AssertionError, match="^Credential access before preflight$"):
            cli.os.environ.get("CALDER_BEARER_TOKEN")
    assert cli.os is original_os
    assert os.environ is original_environ
    assert cli.CalderSyncClient is original_client


@pytest.mark.parametrize("raw", [b'{"version":1,"version":1,"reads":[]}', b'{} {}', b'NaN', b'\xff',
                                b'x' * 65537, b'{"version":true,"reads":[]}',
                                b'{"version":1,"reads":[],"token":"secret"}'])
def test_bad_full_ingress_no_credentials_client_or_value_echo(monkeypatch, capsys, raw):
    ingress(monkeypatch, raw)
    offline_guards(monkeypatch)
    assert cli.main(flags()) == 2
    output = capsys.readouterr()
    assert not output.out and "secret" not in output.err


def test_last_bad_member_and_selector_preflight(monkeypatch, capsys):
    a, _, _ = original_reads()
    value = manifest((a,))
    value["reads"].append({"operation_id": "POST", "path_parameters": {}})
    ingress(monkeypatch, value)
    offline_guards(monkeypatch)
    assert cli.main(flags()) == 2
    ingress(monkeypatch, manifest((a,)))
    assert cli.main(flags() + ["--select", "/~2", "--max-value-bytes", "10", "--max-total-bytes", "20"]) == 2


def test_check_file_stdin_duplicates_and_empty_no_client(monkeypatch, capsys, tmp_path):
    a, _, _ = original_reads()
    value = manifest((a, a))
    offline_guards(monkeypatch)
    ingress(monkeypatch, value)
    assert cli.main(["check-reads", "--input", "-"]) == 0
    first = capsys.readouterr().out
    path = tmp_path / "reads.json"
    path.write_text(json.dumps(value))
    assert cli.main(["check-reads", "--input", str(path)]) == 0
    assert capsys.readouterr().out == first
    ingress(monkeypatch, manifest(()))
    assert cli.main(flags()) == 0
    assert json.loads(capsys.readouterr().out)["delivered"] == 0


def configured(monkeypatch, owner):
    monkeypatch.setenv("CALDER_ENDPOINT", "https://offline.invalid")
    monkeypatch.setenv("CALDER_BEARER_TOKEN", "not-output")
    monkeypatch.setattr(cli, "CalderSyncClient", lambda *_: owner)


def test_ordered_safe_rows_selection_null_and_local_failure(monkeypatch, capsys):
    a, b, c = original_reads()
    owner = scripted_sync_client((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": None}})), HttpStep(b, receipt_for(b, references={"client_order_id": "synthetic-original", "venue_order_id": "x" * 64})),
                                   HttpStep(c, {}, status_code=403)))
    configured(monkeypatch, owner)
    ingress(monkeypatch, manifest((a, b, c)))
    assert cli.main(flags() + ["--select", "/references/venue_order_id", "--max-value-bytes", "32", "--max-total-bytes", "64"]) == 3
    text = capsys.readouterr().out
    rows = [json.loads(line) for line in text.splitlines()]
    assert [r["index"] for r in rows[:-1]] == [0, 1, 2]
    assert rows[0]["values"] == [{"selector_index": 0, "present": True, "value": None}]
    assert rows[1]["ok"] is True and rows[1]["selection_error"] == "selection" and "error" not in rows[1]
    assert rows[2]["error"] == "permission"
    assert rows[-1] == {"kind": "summary", "reason": "complete", "delivered": 3,
                        "succeeded": 1, "failed": 2, "unstarted": 0}
    assert "original-" not in text and "not-output" not in text and owner.closed


def test_per_request_timeout_is_item_exit3(monkeypatch, capsys):
    a, _, _ = original_reads()
    owner = scripted_sync_client((HttpStep(a, fault="timeout"),))
    configured(monkeypatch, owner)
    ingress(monkeypatch, manifest((a,)))
    assert cli.main(flags()) == 3
    assert json.loads(capsys.readouterr().out.splitlines()[0])["error"] == "timeout"


def test_partial_group_deadline_emits_every_ordered_fact(monkeypatch, capsys):
    import asyncio
    a, b, c = original_reads()
    owner = scripted_sync_client((HttpStep(a, receipt_for(a)), HttpStep(b, receipt_for(b), release=asyncio.Event())))
    configured(monkeypatch, owner)
    ingress(monkeypatch, manifest((a, b, c)))
    argv = flags()
    argv[argv.index("--timeout") + 1] = "0.01"
    assert cli.main(argv) == 4
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [r["attempted"] for r in rows[:-1]] == [True, True, False]
    assert rows[-1]["reason"] == "deadline" and rows[-1]["unstarted"] == 1
    assert len(owner.calls) == 2 and owner.closed


def test_follow_fixed_false_error_retirement_and_cap(monkeypatch, capsys):
    a, b, _ = original_reads()
    owner = scripted_sync_client((HttpStep(a, receipt_for(a)), HttpStep(b, {}, status_code=403),
                                   HttpStep(a, receipt_for(a))))
    configured(monkeypatch, owner)
    ingress(monkeypatch, manifest((a, b)))
    assert cli.main(flags("follow")) == 3
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [r["index"] for r in rows[:-1]] == [0, 1, 0]
    assert [r["number"] for r in rows[:-1]] == [1, 1, 2]
    assert rows[-1]["reason"] == "sample_cap" and owner.closed


@pytest.mark.parametrize("failure,exit_code", [(BrokenPipeError(), 0), (KeyboardInterrupt(), 130)])
def test_sink_unwinds_no_normal_summary(monkeypatch, failure, exit_code):
    a, _, _ = original_reads()
    owner = scripted_sync_client((HttpStep(a, receipt_for(a)),))
    configured(monkeypatch, owner)
    ingress(monkeypatch, manifest((a,)))
    rows = []
    def sink(value, **_):
        rows.append(value)
        raise failure
    monkeypatch.setattr(cli, "_write", sink)
    assert cli.main(flags("follow")) == exit_code
    assert len(rows) == 1 and rows[0]["kind"] == "sample" and owner.closed


def test_category_is_closed_not_user_attribute():
    error = CalderClientError()
    error.category = "secret"
    assert cli._read_category(error) == "client"
