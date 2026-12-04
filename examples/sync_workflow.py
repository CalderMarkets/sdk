"""Prepare offline by default; opt into one explicit retained-result read."""
from typing import cast
from calder_markets.types import ReadTask
import argparse
import json
import os
from typing import Any

from calder_markets import CalderSyncClient, RequestOptions, prepare_operation

READ = "read_request"


def read_retained(endpoint: str, bearer: str, account_id: str, task: ReadTask, request_key: str, timeout: float) -> dict[str, Any]:
    prepared = prepare_operation(READ, path_parameters={**{"account_id": account_id, "request_key": request_key}, "task": task})
    with CalderSyncClient(endpoint, bearer) as client:
        result = client.execute_with_info(prepared, options=RequestOptions(timeout))
    return {"data": result.data, "status_code": result.status_code, "elapsed_seconds": result.elapsed_seconds}


def main() -> None:
    parser = argparse.ArgumentParser(description="Same-thread retained-result integration")
    parser.add_argument("--read", action="store_true", help="Explicitly read the configured existing request")
    parser.add_argument("--timeout", type=float, default=150.0)
    args = parser.parse_args()
    options = RequestOptions(args.timeout)
    if not args.read:
        prepared = prepare_operation(READ, path_parameters={**{"account_id": "sample-account", "request_key": "existing-key"}, "task": "ordinary_order"})
        print(json.dumps(prepared.render()))
        return
    names = ("CALDER_ENDPOINT", "CALDER_BEARER_TOKEN", "CALDER_ACCOUNT_ID", "CALDER_TASK", "CALDER_REQUEST_KEY")
    if any(not os.environ.get(name) for name in names):
        parser.error("Set endpoint, protected bearer, account and existing request identity")
    endpoint, bearer, account, task, key = (os.environ[name] for name in names)
    if task not in ("ordinary_order", "market_making", "timed"):
        parser.error("Explicit supported task required")
    selected_task = cast(ReadTask, task)
    result = read_retained(endpoint, bearer, account, selected_task, key, options.timeout)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
