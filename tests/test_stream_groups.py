"""Per-identity open/receive/parse ownership, without an all-open barrier."""
import asyncio
import json

import pytest

from calder_markets import CalderClientError, CalderPollingTimeout, CalderStreamError
from calder_markets.stream_groups import group_request_snapshots
from calder_markets.testing import CommonStreamScript, StreamFrame, scripted_client
from examples.group_common_streams import demonstrate, frame as example_frame

def frame(key):
    return example_frame(key, account="acct")


@pytest.mark.asyncio
async def test_fixture_error_does_not_close_successful_sibling():
    result = await demonstrate()
    assert result == {"events": [{"index": 1, "error": True}, {"index": 0, "state": "active"}],
                      "closed": True}


class ControlledStream:
    def __init__(self, key):
        self.key = key
        self.closed = False
        self.receiving = asyncio.Event()
        self.release = asyncio.Event()
        self.closed_event = asyncio.Event()

    async def receive(self):
        self.receiving.set()
        await self.release.wait()
        return json.loads(frame(self.key))

    async def close(self):
        self.closed = True
        self.closed_event.set()


class OpenClient:
    def __init__(self):
        self.a = ControlledStream("a")
        self.b_started = asyncio.Event()
        self.b_release = asyncio.Event()
        self.b = ControlledStream("b")
        self.fail_b = False
        self.late_b = False

    async def stream(self, account_id, task, key):
        if key == "a":
            return self.a
        self.b_started.set()
        try:
            await self.b_release.wait()
        except asyncio.CancelledError:
            if not self.late_b:
                raise
            return self.b
        if self.fail_b:
            raise CalderStreamError()
        return self.b


@pytest.mark.asyncio
@pytest.mark.parametrize("policy", ["isolate", "fail_fast"])
async def test_a_opens_b_handshake_fails_with_exact_sibling_policy(policy):
    client = OpenClient()
    client.fail_b = True
    async with group_request_snapshots(client, (("acct", "ordinary_order", "a"), ("acct", "ordinary_order", "b")),
                                       timeout=2, max_snapshots=2, failure_policy=policy) as events:
        task = asyncio.create_task(anext(events))
        await asyncio.wait_for(client.a.receiving.wait(), 1)
        await asyncio.wait_for(client.b_started.wait(), 1)
        client.b_release.set()
        if policy == "fail_fast":
            with pytest.raises(CalderStreamError):
                await task
            assert client.a.closed
        else:
            result = await task
            assert result.index == 1 and isinstance(result.value, CalderStreamError)
            assert not client.a.closed
            client.a.release.set()
            assert (await anext(events)).index == 0
    assert client.a.closed


@pytest.mark.asyncio
async def test_ready_a_delivers_while_b_handshake_is_pending_and_late_b_closes():
    client = OpenClient()
    client.late_b = True
    async with group_request_snapshots(client, (("acct", "ordinary_order", "a"), ("acct", "ordinary_order", "b")),
                                       timeout=2, max_snapshots=3, failure_policy="isolate") as events:
        task = asyncio.create_task(anext(events))
        await asyncio.wait_for(client.a.receiving.wait(), 1)
        await asyncio.wait_for(client.b_started.wait(), 1)
        client.a.release.set()
        value = await task
        assert value.index == 0 and not client.b_release.is_set()
    assert client.a.closed and client.b.closed
    assert not client.b.receiving.is_set()  # Late acquired stream never emits.


@pytest.mark.asyncio
async def test_external_cancellation_closes_late_acquisition_without_emission():
    client = OpenClient()
    client.late_b = True
    async with group_request_snapshots(client, (("acct", "ordinary_order", "a"), ("acct", "ordinary_order", "b")),
                                       timeout=2, max_snapshots=3, failure_policy="isolate") as events:
        task = asyncio.create_task(anext(events))
        await asyncio.wait_for(client.a.receiving.wait(), 1)
        await asyncio.wait_for(client.b_started.wait(), 1)
        task.cancel("external")
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        assert caught.value.args == ("external",)
    assert client.a.closed and client.b.closed and not client.b.receiving.is_set()


@pytest.mark.asyncio
async def test_group_deadline_closes_pending_and_late_openers():
    client = OpenClient()
    client.late_b = True
    async with group_request_snapshots(client, (("acct", "ordinary_order", "a"), ("acct", "ordinary_order", "b")),
                                       timeout=0.03, max_snapshots=3, failure_policy="isolate") as events:
        with pytest.raises(CalderPollingTimeout):
            await anext(events)
    assert client.a.closed and client.b.closed and not client.b.receiving.is_set()


@pytest.mark.asyncio
async def test_wrong_key_isolated_and_no_implicit_eof():
    fixture = scripted_client(common_streams=(
        CommonStreamScript("acct", "ordinary_order", "a", (StreamFrame("text", frame("wrong")),)),
        CommonStreamScript("acct", "ordinary_order", "b", (StreamFrame("text", frame("b")),)),
    ))
    async with fixture as client:
        async with group_request_snapshots(client, (("acct", "ordinary_order", "a"), ("acct", "ordinary_order", "b")),
                                           timeout=1, max_snapshots=2, failure_policy="isolate") as events:
            values = [value async for value in events]
            assert values[0].index == 0 and isinstance(values[0].value, CalderStreamError)
            assert values[1].index == 1 and values[1].value["request_key"] == "b"
    assert fixture.closed


@pytest.mark.asyncio
async def test_complete_identity_preflight_empty_input_and_bad_policy():
    async with scripted_client() as client:
        for identities in ((("a", "b"), ("a", "bad/key")), (("a",),), iter(())):
            with pytest.raises((TypeError, ValueError)):
                group_request_snapshots(client, identities, timeout=1, max_snapshots=1, failure_policy="isolate")
        with pytest.raises(ValueError):
            group_request_snapshots(client, (), timeout=1, max_snapshots=1, failure_policy="auto")
        async with group_request_snapshots(client, (), timeout=1, max_snapshots=1, failure_policy="isolate") as events:
            assert [value async for value in events] == []


@pytest.mark.asyncio
async def test_ready_sibling_is_not_starved_by_always_ready_source():
    client = OpenClient()
    completed_b = asyncio.Event()
    original = client.b.receive
    async def receive_b():
        value = await original()
        completed_b.set()
        return value
    client.b.receive = receive_b
    client.b_release.set()
    client.a.release.set()
    async with group_request_snapshots(client, (("acct", "ordinary_order", "a"), ("acct", "ordinary_order", "b")),
                                       timeout=2, max_snapshots=3, failure_policy="isolate") as events:
        first = await anext(events)
        assert first.index == 0
        await asyncio.wait_for(client.b.receiving.wait(), 1)
        client.b.release.set()
        await asyncio.wait_for(completed_b.wait(), 1)
        second = await anext(events)
        assert second.index == 1
    assert client.a.closed and client.b.closed
