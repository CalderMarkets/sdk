"""Two original common streams, indexed native snapshots and isolated error."""
import asyncio
import json

from calder_markets import CalderClientError
from calder_markets.stream_groups import group_request_snapshots
from calder_markets.testing import CommonStreamScript, StreamFrame, scripted_client


def frame(key: str, state: str = "example") -> str:
    return json.dumps({"mandate_id": "example-mandate", "executor_id": "example-executor",
                       "request_key": key, "state": state, "outcome": None, "reconciliation": None})


async def demonstrate():
    first_started, second_started = asyncio.Event(), asyncio.Event()
    release = asyncio.Event()
    fixture = scripted_client(common_streams=(
        CommonStreamScript("example-account", "original-a", (
            StreamFrame("text", frame("original-a"), started=first_started, release=release),
        )),
        CommonStreamScript("example-account", "original-b", (
            StreamFrame("error", started=second_started),
        )),
    ))
    observed: list[dict[str, int | bool | str]] = []
    async with fixture as client:
        async with group_request_snapshots(client, (("example-account", "original-a"),
                                                    ("example-account", "original-b")),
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
            observed.append({"index": second.index, "state": second.value["state"]})
            # Explicit early exit owns both streams, not the borrowed client.
        fixture.assert_complete()
    return {"events": observed, "closed": fixture.closed}


def main() -> None:
    print(json.dumps(asyncio.run(demonstrate()), indent=2))


if __name__ == "__main__":
    main()
