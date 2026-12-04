"""Two original common streams, indexed native snapshots and isolated error."""
from examples.typed_configuration import stream_receipt
import asyncio
import json

from calder_markets import CalderClientError
from calder_markets.stream_groups import group_request_snapshots
from calder_markets.testing import CommonStreamScript, StreamFrame, scripted_client


def frame(key: str, state: str = "active", *, account: str = "example-account") -> str:
    return json.dumps(stream_receipt(account, "ordinary_order", key, worker=state))


async def demonstrate():
    first_started, second_started = asyncio.Event(), asyncio.Event()
    release = asyncio.Event()
    fixture = scripted_client(common_streams=(
        CommonStreamScript("example-account", "ordinary_order", "original-a", (
            StreamFrame("text", frame("original-a"), started=first_started, release=release),
        )),
        CommonStreamScript("example-account", "ordinary_order", "original-b", (
            StreamFrame("error", started=second_started),
        )),
    ))
    observed: list[dict[str, int | bool | str]] = []
    async with fixture as client:
        async with group_request_snapshots(client, (("example-account", "ordinary_order", "original-a"),
                                                    ("example-account", "ordinary_order", "original-b")),
                                           timeout=2, max_snapshots=2, failure_policy="isolate") as events:
            first = await anext(events)
            if first.index != 1 or not isinstance(first.value, CalderClientError):
                raise AssertionError("Independent error was not isolated")
            await asyncio.wait_for(first_started.wait(), 1)
            await asyncio.wait_for(second_started.wait(), 1)
            observed.append({"index": first.index, "error": True})
            release.set()
            second = await anext(events)
            if isinstance(second.value, CalderClientError):
                raise AssertionError("Successful sibling did not survive")
            if "worker" not in second.value:
                raise AssertionError("Successful sibling did not report a worker")
            worker = second.value["worker"]
            if worker["availability"] != "reported":
                raise AssertionError("Successful sibling worker state was not reported")
            observed.append({"index": second.index, "state": worker["state"]})
            # Explicit early exit owns both streams, not the borrowed client.
        fixture.assert_complete()
    return {"events": observed, "closed": fixture.closed}


def main() -> None:
    print(json.dumps(asyncio.run(demonstrate()), indent=2))


if __name__ == "__main__":
    main()
