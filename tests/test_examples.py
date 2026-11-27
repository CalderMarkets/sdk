"""Execute examples against synthetic transport, including installed-consumer use."""
import asyncio
import importlib
import sys

import pytest

from conftest import Reply, StreamConnection, text_frame
from examples.read_request import ReadSettings, read_retained, render_result
from examples.observe_request import observe_frames, observe_until
from examples.offline_workflow import demonstrate


@pytest.fixture
def settings():
    return ReadSettings("https://scoped.invalid", "synthetic-bearer", "acct", "original")


def test_settings_are_explicit_and_bearer_is_not_in_repr():
    value = ReadSettings.from_environment({
        "CALDER_ENDPOINT": "https://scoped.invalid", "CALDER_BEARER_TOKEN": "synthetic-private-value",
        "CALDER_ACCOUNT_ID": "acct", "CALDER_REQUEST_KEY": "original",
    })
    assert "synthetic-private-value" not in repr(value)
    assert value.account_id == "acct"
    assert value.request_key == "original"
    with pytest.raises(ValueError) as caught:
        ReadSettings.from_environment({"CALDER_BEARER_TOKEN": "synthetic-private-value"})
    assert "CALDER_ENDPOINT" in str(caught.value)
    assert "synthetic-private-value" not in str(caught.value)


@pytest.mark.asyncio
async def test_read_example_is_one_get(client, sessions, settings):
    async with client:
        value = {"decimal": "0.01000"}
        sessions[0].replies.append(Reply(value))
        assert await read_retained(client, settings) is value
        assert sessions[0].sent[0].method == "GET"
        assert len(sessions[0].sent) == 1
    assert '"0.01000"' in render_result(value)


@pytest.mark.asyncio
async def test_observe_example_reads_then_receives_exact_frame_budget(client, sessions, settings):
    async with client:
        sessions[0].replies.append(Reply({"retained": True}))
        connection = StreamConnection([text_frame('{"n":1}'), text_frame('{"n":2}')])
        sessions[0].connections.append(connection)
        assert await observe_frames(client, settings, count=2, receive_timeout=1) == [
            {"retained": True}, {"n": 1}, {"n": 2},
        ]
        assert connection.receive_count == 2
        assert connection.close_count == 1
        assert [s.method for s in sessions[0].sent] == ["GET"]


@pytest.mark.asyncio
async def test_observe_example_closes_when_receive_budget_expires(client, sessions, settings):
    class SlowConnection(StreamConnection):
        async def receive(self):
            await asyncio.Event().wait()
    async with client:
        sessions[0].replies.append(Reply({}))
        connection = SlowConnection()
        sessions[0].connections.append(connection)
        with pytest.raises(asyncio.TimeoutError):
            await observe_frames(client, settings, count=1, receive_timeout=0.01)
        assert connection.closed
        assert len(sessions[0].sockets) == 1
        assert [s.method for s in sessions[0].sent] == ["GET"]


@pytest.mark.asyncio
@pytest.mark.parametrize("count,timeout", [(0, 1), (101, 1), (True, 1), (1, 0), (1, 151)])
async def test_bad_observation_budget_never_sends(client, sessions, settings, count, timeout):
    async with client:
        with pytest.raises(ValueError):
            await observe_frames(client, settings, count=count, receive_timeout=timeout)
        assert sessions[0].sent == []
        assert sessions[0].sockets == []


@pytest.mark.asyncio
async def test_wait_example_uses_caller_chosen_serving_field(client, sessions, settings):
    async with client:
        sessions[0].replies.append(Reply({"application_field": "my-final"}))
        value = await observe_until(client, settings, field_name="application_field", final_labels=["my-final"], timeout=1)
        assert value == {"application_field": "my-final"}
        assert [s.method for s in sessions[0].sent] == ["GET"]


@pytest.mark.asyncio
async def test_offline_write_example_never_uses_real_network():
    result = await demonstrate()
    assert result["methods"] == ["POST", "GET", "POST"]
    assert result["created"] == {"example_only": "submission acknowledged"}
    assert result["observed"] == {"observation": "synthetic"}
    assert result["retained"]["config"]["amount"] == "0.1000"


@pytest.mark.parametrize("module", [
    "read_request", "observe_request",
    "typed_configuration", "offline_workflow", "consume_snapshots", "sync_workflow",
    "collect_originals", "follow_originals", "group_common_streams",
    "sync_collect_originals", "sync_follow_originals", "sync_group_common_streams", "select_read_values",
    "observe_read_values", "sync_read_values", "handle_raw_response", "cancel_raw_response",
    "concurrent_original_conversations", "sync_offline_application",
])
def test_import_has_no_io_or_credential_requirement(monkeypatch, module):
    for name in ("CALDER_ENDPOINT", "CALDER_BEARER_TOKEN", "CALDER_ACCOUNT_ID", "CALDER_REQUEST_KEY"):
        monkeypatch.delenv(name, raising=False)
    imported = importlib.reload(importlib.import_module("examples." + module))
    assert callable(imported.main)


@pytest.fixture
def command_environment(monkeypatch):
    for name, value in {"CALDER_ENDPOINT": "https://scoped.invalid", "CALDER_BEARER_TOKEN": "synthetic-command-private",
                        "CALDER_ACCOUNT_ID": "acct", "CALDER_REQUEST_KEY": "original"}.items():
        monkeypatch.setenv(name, value)


def invoke_main(monkeypatch, module, argv):
    monkeypatch.setattr(sys, "argv", [module] + argv)
    importlib.import_module("examples." + module).main()


@pytest.mark.parametrize("args", [
    ["--until-field", "state"], ["--final-label", "done"], ["--timeout", "1"],
    ["--until-field", "", "--final-label", "done", "--timeout", "1"],
    ["--until-field", "state", "--final-label", "done", "--timeout", "inf"],
    ["--until-field", "state", "--final-label", "done", "--timeout", "1", "--frames", "1"],
    ["--frames", "0"], ["--receive-timeout", "nan"],
])
def test_observation_main_rejects_bad_options_before_open(monkeypatch, sessions, command_environment, args):
    with pytest.raises(SystemExit) as caught:
        invoke_main(monkeypatch, "observe_request", args)
    assert caught.value.code == 2 and sessions == []


def test_observation_main_until_and_frame_modes(monkeypatch, sessions, command_environment, capsys):
    from conftest import Session
    opened = []
    def factory(**kwargs):
        session = Session(**kwargs)
        session.replies.append(Reply({"selected": "done", "amount": "0.0100"}))
        session.connections.append(StreamConnection([text_frame('{"event":"example"}')]))
        opened.append(session)
        return session
    monkeypatch.setattr("aiohttp.ClientSession", factory)
    invoke_main(monkeypatch, "observe_request", ["--until-field", "selected", "--final-label", "done", "--timeout", "1"])
    assert '"0.0100"' in capsys.readouterr().out
    assert [x.method for x in opened[0].sent] == ["GET"] and not opened[0].sockets
    invoke_main(monkeypatch, "observe_request", ["--frames", "1", "--receive-timeout", "1"])
    assert '"event"' in capsys.readouterr().out
    assert len(opened[1].sent) == len(opened[1].sockets) == 1
    assert all(s.closed and s.close_count == 1 for s in opened)


def test_observation_main_deadline_is_safe_nonzero(monkeypatch, command_environment, capsys):
    from conftest import Session
    opened = []
    def factory(**kwargs):
        session = Session(**kwargs)
        session.replies.append(Reply({"selected": None, "private": "do-not-print"}))
        opened.append(session)
        return session
    monkeypatch.setattr("aiohttp.ClientSession", factory)
    with pytest.raises(SystemExit) as caught:
        invoke_main(monkeypatch, "observe_request", ["--until-field", "selected", "--final-label", "done", "--timeout", "0.01"])
    output = capsys.readouterr()
    assert caught.value.code == 1 and "observation_deadline" in output.err
    assert "do-not-print" not in output.err + output.out
    assert len(opened[0].sent) == 1 and opened[0].closed


@pytest.mark.parametrize("status,category", [(401, "authentication"), (429, "rate_limit")])
@pytest.mark.parametrize("module,args", [("observe_request", ["--frames", "1"])])
def test_main_expected_failures_are_safe_and_nonzero(monkeypatch, command_environment, capsys, status, category, module, args):
    from conftest import Session
    opened = []
    def factory(**kwargs):
        session = Session(**kwargs)
        session.replies.append(Reply("private-response", status=status))
        opened.append(session)
        return session
    monkeypatch.setattr("aiohttp.ClientSession", factory)
    with pytest.raises(SystemExit) as caught:
        invoke_main(monkeypatch, module, args)
    output = capsys.readouterr()
    assert caught.value.code == 1 and category in output.err and str(status) in output.err
    assert "private-response" not in output.err + output.out
    assert len(opened[0].sent) == 1 and opened[0].closed


@pytest.mark.parametrize("module,args", [("observe_request", [])])
def test_command_cancellation_propagates_and_closes(monkeypatch, command_environment, module, args):
    from conftest import Session
    opened = []
    def factory(**kwargs):
        session = Session(**kwargs)
        session.replies.append(asyncio.CancelledError())
        opened.append(session)
        return session
    monkeypatch.setattr("aiohttp.ClientSession", factory)
    with pytest.raises(asyncio.CancelledError):
        invoke_main(monkeypatch, module, args)
    assert opened[0].closed and len(opened[0].sent) == 1


@pytest.mark.asyncio
async def test_supplement_async_recipes_complete_public_paths():
    from examples.select_read_values import demonstrate as selection
    from examples.observe_read_values import demonstrate as observation
    from examples.handle_raw_response import demonstrate as raw
    from examples.cancel_raw_response import demonstrate as cancellation
    selected = await selection()
    assert selected[0]["value"] == "0.0100" and selected[1]["present"] and not selected[2]["present"]
    observed = await observation()
    assert any(e["terminal"] and not e["changes"] for e in observed)
    handled = await raw()
    assert not handled["first"]["available"] and handled["independent"]["available"]
    canceled = await cancellation()
    assert canceled["canceled"] and not canceled["committed"] and not canceled["released"] and canceled["closed"]


def test_supplement_sync_public_recipe_and_offline_plans(monkeypatch, capsys):
    from examples.sync_offline_application import demonstrate
    result = demonstrate()
    assert result["closed"] and result["grouped"]["retained_status"] == 200
    for module, args in (("sync_collect_originals", []), ("sync_follow_originals", []),
                         ("sync_group_common_streams", ["--failure-policy", "isolate"])):
        invoke_main(monkeypatch, module, args)
        assert '"sends": 0' in capsys.readouterr().out
