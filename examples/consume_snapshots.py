"""Bounded serial application callbacks; offline route inspection by default."""
from typing import cast
from calder_markets.types import StreamTask
import argparse
import asyncio
import json
import os

from calder_markets import CalderClient, CalderSyncClient, consume_request_snapshots, prepare_operation
from calder_markets.types.responses import StreamTaskResponse


def display(snapshot: StreamTaskResponse) -> None:
    print(json.dumps(snapshot, ensure_ascii=False), flush=True)


async def observe_async(endpoint: str, bearer: str, account: str, task: StreamTask, key: str, count: int, timeout: float) -> int:
    async def on_snapshot(snapshot: StreamTaskResponse) -> None:
        display(snapshot)
        # Application persistence can be awaited here: the next receive waits.
    async with CalderClient(endpoint, bearer) as client:
        return await consume_request_snapshots(client, account, task, key, on_snapshot, max_snapshots=count, timeout=timeout)


def observe_sync(endpoint: str, bearer: str, account: str, task: StreamTask, key: str, count: int, timeout: float) -> int:
    with CalderSyncClient(endpoint, bearer) as client:
        return client.consume_request_snapshots(account, task, key, display, max_snapshots=count, timeout=timeout)


def main() -> None:
    parser = argparse.ArgumentParser(description="Explicit bounded snapshot callbacks")
    parser.add_argument("--observe", choices=("sync", "async"))
    parser.add_argument("--max-snapshots", type=int)
    parser.add_argument("--timeout", type=float)
    args = parser.parse_args()
    if args.observe is None:
        if args.max_snapshots is not None or args.timeout is not None:
            parser.error("Select observation mode with both bounds")
        prepared = prepare_operation("read_request",
                                     path_parameters={**{"account_id": "sample-account", "request_key": "existing-key"}, "task": "ordinary_order"})
        print(json.dumps(prepared.render()))
        return
    if args.max_snapshots is None or args.timeout is None:
        parser.error("Both duration and snapshot bounds are required")
    names = ("CALDER_ENDPOINT", "CALDER_BEARER_TOKEN", "CALDER_ACCOUNT_ID", "CALDER_TASK", "CALDER_REQUEST_KEY")
    if any(not os.environ.get(name) for name in names):
        parser.error("Set endpoint, protected bearer, account and existing request identity")
    endpoint, bearer, account, task, key = (os.environ[name] for name in names)
    if task not in ("ordinary_order", "market_making"):
        parser.error("Explicit supported task required")
    selected_task = cast(StreamTask, task)
    if args.observe == "async":
        asyncio.run(observe_async(endpoint, bearer, account, selected_task, key, args.max_snapshots, args.timeout))
    else:
        observe_sync(endpoint, bearer, account, selected_task, key, args.max_snapshots, args.timeout)


if __name__ == "__main__":
    main()
