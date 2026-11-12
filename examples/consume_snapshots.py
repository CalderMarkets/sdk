"""Bounded serial application callbacks; offline route inspection by default."""
import argparse
import asyncio
import json
import os

from calder_markets import CalderClient, CalderSyncClient, consume_request_snapshots, prepare_operation
from calder_markets.types.responses import RequestSnapshot


def display(snapshot: RequestSnapshot) -> None:
    print(json.dumps(snapshot, ensure_ascii=False), flush=True)


async def observe_async(endpoint: str, bearer: str, account: str, key: str, count: int, timeout: float) -> int:
    async def on_snapshot(snapshot: RequestSnapshot) -> None:
        display(snapshot)
        # Application persistence can be awaited here: the next receive waits.
    async with CalderClient(endpoint, bearer) as client:
        return await consume_request_snapshots(client, account, key, on_snapshot, max_snapshots=count, timeout=timeout)


def observe_sync(endpoint: str, bearer: str, account: str, key: str, count: int, timeout: float) -> int:
    with CalderSyncClient(endpoint, bearer) as client:
        return client.consume_request_snapshots(account, key, display, max_snapshots=count, timeout=timeout)


def main() -> None:
    parser = argparse.ArgumentParser(description="Explicit bounded snapshot callbacks")
    parser.add_argument("--observe", choices=("sync", "async"))
    parser.add_argument("--max-snapshots", type=int)
    parser.add_argument("--timeout", type=float)
    args = parser.parse_args()
    if args.observe is None:
        if args.max_snapshots is not None or args.timeout is not None:
            parser.error("Select observation mode with both bounds")
        prepared = prepare_operation("read_v1_accounts__account_id__requests__request_key__get",
                                     path_parameters={"account_id": "sample-account", "request_key": "existing-key"})
        print(json.dumps(prepared.render()))
        return
    if args.max_snapshots is None or args.timeout is None:
        parser.error("Both duration and snapshot bounds are required")
    names = ("CALDER_ENDPOINT", "CALDER_BEARER_TOKEN", "CALDER_ACCOUNT_ID", "CALDER_REQUEST_KEY")
    if any(not os.environ.get(name) for name in names):
        parser.error("Set endpoint, protected bearer, account and existing request identity")
    endpoint, bearer, account, key = (os.environ[name] for name in names)
    if args.observe == "async":
        asyncio.run(observe_async(endpoint, bearer, account, key, args.max_snapshots, args.timeout))
    else:
        observe_sync(endpoint, bearer, account, key, args.max_snapshots, args.timeout)


if __name__ == "__main__":
    main()
