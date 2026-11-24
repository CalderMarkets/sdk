"""Offline plan by default; explicitly collect caller-specified retained reads."""
import argparse
import json
import os

from calder_markets import (CalderPollingTimeout, CalderSyncClient, ExecutionResult,
                            RequestOptions, prepare_operation)


def prepare_originals(account, common, timed, *, connection=False):
    operations = [prepare_operation(operation, path_parameters={"account_id": account, "request_key": key})
                  for operation, key in (("read_v1_accounts__account_id__requests__request_key__get", common),
                                         ("read_timed_v1_accounts__account_id__timed_execution__request_key__get", timed))]
    if connection:
        operations.append(prepare_operation("agent_connection_check_v1_accounts__account_id__connection_check_get",
                                            path_parameters={"account_id": account}))
    return tuple(operations)


def settings(action):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--" + action, action="store_true")
    parser.add_argument("--account-id", default="sample-account")
    parser.add_argument("--common-key", default="original-common")
    parser.add_argument("--timed-key", default="original-timed")
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=10)
    parser.add_argument("--request-timeout", type=float, default=3)
    parser.add_argument("--max-response-bytes", type=int, default=65536)
    args = parser.parse_args()
    # Full local validation precedes any credential lookup or normal client.
    RequestOptions(args.timeout)
    if type(args.concurrency) is not int or args.concurrency < 1:
        raise ValueError("Positive concurrency required")
    options = RequestOptions(args.request_timeout, args.max_response_bytes)
    originals = prepare_originals(args.account_id, args.common_key, args.timed_key)
    return args, originals, options


def open_client():
    endpoint, bearer = os.environ.get("CALDER_ENDPOINT"), os.environ.get("CALDER_BEARER_TOKEN")
    if not endpoint or not bearer:
        raise ValueError("Set endpoint and protected bearer for explicit retained reads")
    return CalderSyncClient(endpoint, bearer)


def collect_application(client, originals, *, concurrency, timeout, options):
    facts = []
    deadline = False
    for outcome in client.collect_reads(originals, concurrency=concurrency, timeout=timeout, options=options):
        if isinstance(outcome.value, ExecutionResult):
            disposition = "available"
        elif isinstance(outcome.value, CalderPollingTimeout):
            disposition = "deadline" if outcome.attempted else "unstarted"
            deadline = True
        else:
            disposition = "unavailable"
        facts.append({"index": outcome.index, "attempted": outcome.attempted, "disposition": disposition})
    # A local deadline never resubmits a read or changes the caller's identity.
    return {"facts": facts, "deadline": deadline}


def main():
    args, originals, options = settings("read")
    if not args.read:
        print(json.dumps({"plan": "collect", "reads": len(originals), "sends": 0}))
        return
    with open_client() as client:
        result = collect_application(client, originals, concurrency=args.concurrency,
                                     timeout=args.timeout, options=options)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
