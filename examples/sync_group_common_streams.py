"""Explicit common-stream grouping; early close keeps the borrowed client usable."""
import argparse
import json
import os

from calder_markets import CalderClientError, CalderSyncClient, RequestOptions, prepare_operation


def group_application(client, identities, retained, *, failure_policy):
    observed = []
    with client.group_request_snapshots(identities, timeout=5, max_snapshots=4,
                                         failure_policy=failure_policy) as events:
        for event in events:
            failed = isinstance(event.value, CalderClientError)
            observed.append({"index": event.index, "available": not failed})
            if not failed:
                break
    # Only existing common handles were streamed. This explicit GET is not
    # reconciliation of a timed key, and proves the client is still borrowed.
    result = client.execute_with_info(retained, options=RequestOptions(2, 65536))
    return {"streams": observed, "retained_status": result.status_code}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--observe", action="store_true")
    parser.add_argument("--account-id", default="sample-account")
    parser.add_argument("--common-keys", nargs=2, default=("common-a", "common-b"))
    parser.add_argument("--failure-policy", choices=("isolate", "fail_fast"), required=True)
    args = parser.parse_args()
    identities = tuple((args.account_id, key) for key in args.common_keys)
    prepared = tuple(prepare_operation("read_v1_accounts__account_id__requests__request_key__get",
                                       path_parameters={"account_id": account, "request_key": key})
                     for account, key in identities)
    if not args.observe:
        print(json.dumps({"plan": "common-streams", "streams": len(identities), "sends": 0}))
        return
    with CalderSyncClient(os.environ["CALDER_ENDPOINT"], os.environ["CALDER_BEARER_TOKEN"]) as client:
        result = group_application(client, identities, prepared[0], failure_policy=args.failure_policy)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
