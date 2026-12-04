"""Offline prepare/validate and bounded account-bound read/watch commands."""
import argparse
from collections.abc import Sequence
import json
import math
import os
from pathlib import Path
import sys
from typing import Any, NoReturn

from .errors import (CalderClientError, CalderPollingTimeout, CalderTimeoutError,
                     CalderAuthenticationError, CalderPermissionError, CalderRateLimitError,
                     CalderTransportError, CalderResponseError, CalderStatusError)
from .diagnostics import ExecutionResult
from .read_values import _Selection, ReadValueSelectionError
from .polling import _positive
from .traversal import _positive_count
from .options import RequestOptions
from .preparation import OMITTED, _operation, prepare_operation
from .sync import CalderSyncClient
from .validation import validate_configuration

# Explicit public read surface, not an inference that every GET is CLI-safe.
_READ_OPERATIONS = frozenset({'check_connection', 'read_request'})


class _Usage(ValueError):
    pass


class _Parser(argparse.ArgumentParser):
    def __init__(self, *args: Any, **kwargs: Any):
        kwargs["allow_abbrev"] = False
        super().__init__(*args, **kwargs)

    def error(self, message: str) -> NoReturn:
        raise _Usage("Invalid command arguments")


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(prog="calder", description="Calder Markets integration toolkit")
    commands = parser.add_subparsers(dest="command", required=True)
    for command, selector in (("validate", "schema"), ("prepare", "operation")):
        child = commands.add_parser(command)
        child.add_argument("--" + selector, required=True)
        child.add_argument("--input", required=True)
    read = commands.add_parser("read")
    read.add_argument("--operation", required=True)
    read.add_argument("--account-id", required=True)
    read.add_argument("--request-key")
    read.add_argument("--task", choices=("ordinary_order", "market_making", "timed"))
    read.add_argument("--offset", type=int)
    read.add_argument("--timeout", type=float, default=150.0)
    watch = commands.add_parser("watch")
    watch.add_argument("--account-id", required=True)
    watch.add_argument("--request-key", required=True)
    watch.add_argument("--task", required=True, choices=("ordinary_order", "market_making"))
    watch.add_argument("--max-snapshots", type=int, required=True)
    watch.add_argument("--timeout", type=float, required=True)
    check = commands.add_parser("check-reads")
    check.add_argument("--input", required=True)
    for name in ("collect", "follow"):
        child = commands.add_parser(name)
        child.add_argument("--input", required=True)
        child.add_argument("--concurrency", type=int, required=True)
        child.add_argument("--timeout", type=float, required=True)
        child.add_argument("--request-timeout", type=float, required=True)
        child.add_argument("--max-response-bytes", type=int, required=True)
        child.add_argument("--select", action="append")
        child.add_argument("--max-value-bytes", type=int)
        child.add_argument("--max-total-bytes", type=int)
        if name == "follow":
            child.add_argument("--interval", type=float, required=True)
            child.add_argument("--max-samples", type=int, required=True)
    return parser


def _write(value: Any, *, error: bool = False) -> None:
    text = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n"
    output = sys.stderr if error else sys.stdout
    try:
        descriptor = output.fileno()
    except (AttributeError, OSError):
        output.write(text)
        output.flush()
    else:
        remaining = memoryview(text.encode("utf-8"))
        while remaining:
            written = os.write(descriptor, remaining)
            if written == 0:
                raise BrokenPipeError()
            remaining = remaining[written:]


def _error(code: str, message: str, exit_code: int) -> int:
    _write({"error": {"code": code, "message": message}}, error=True)
    return exit_code


def _input(location: str) -> Any:
    if location == "-":
        source = getattr(sys.stdin, "buffer", sys.stdin).read()
        text = source.decode("utf-8") if isinstance(source, bytes) else source
    else:
        text = Path(location).read_text(encoding="utf-8")
    def reject_constant(_: str) -> None:
        raise ValueError("JSON value required")
    return json.loads(text, parse_constant=reject_constant)


def _offline(args: argparse.Namespace) -> int:
    value = _input(args.input)
    if args.command == "validate":
        issues = validate_configuration(args.schema, value)
        if issues:
            # Paths contain schema field names/indexes or the generic '*' marker.
            _write({"error": {"code": "structure", "message": "Configuration structure differs",
                              "issues": [{"path": list(i.path), "code": i.code} for i in issues]}}, error=True)
            return 2
        _write({"valid": True})
        return 0
    if (not isinstance(value, dict) or "path_parameters" not in value
            or set(value) - {"path_parameters", "query_parameters", "body"}):
        raise _Usage("Invalid preparation envelope")
    if (not isinstance(value["path_parameters"], dict)
            or ("query_parameters" in value and not isinstance(value["query_parameters"], dict))):
        raise _Usage("Invalid preparation parameters")
    prepared = prepare_operation(
        args.operation, path_parameters=value["path_parameters"],
        query_parameters=value.get("query_parameters"), body=value.get("body", OMITTED),
    )
    _write(prepared.render())
    return 0


def _read_prepared(args: argparse.Namespace):
    if args.operation not in _READ_OPERATIONS:
        raise _Usage("Operation is not a CLI read")
    operation = _operation(args.operation)
    parameters = operation.get("parameters", [])
    path_names = {p["name"] for p in parameters if p["in"] == "path"}
    if ("request_key" in path_names) != (args.request_key is not None):
        raise _Usage("Request key does not match operation")
    query_names = {p["name"] for p in parameters if p["in"] == "query"}
    if args.offset is not None and "offset" not in query_names:
        raise _Usage("Offset does not match operation")
    if ("task" in path_names) != (args.task is not None):
        raise _Usage("Task does not match operation")
    paths = {"account_id": args.account_id}
    if args.task is not None:
        paths["task"] = args.task
    if args.request_key is not None:
        paths["request_key"] = args.request_key
    return prepare_operation(args.operation, path_parameters=paths,
                             query_parameters={} if args.offset is None else {"offset": args.offset})


def _online(args: argparse.Namespace) -> int:
    options = RequestOptions(args.timeout)
    prepared = _read_prepared(args) if args.command == "read" else None
    if args.command == "watch":
        from .serialization import segment
        from .traversal import _positive_count
        segment(args.account_id, 256)
        segment(args.request_key)
        _positive_count(args.max_snapshots)
    endpoint = os.environ.get("CALDER_ENDPOINT")
    bearer = os.environ.get("CALDER_BEARER_TOKEN")
    if not endpoint or not bearer:
        raise _Usage("Online configuration missing")
    # No loopback flag, proxy input, token argv or arbitrary execution command.
    with CalderSyncClient(endpoint, bearer) as client:
        if prepared is not None:
            _write(client.execute(prepared, options=options))
        else:
            client.consume_request_snapshots(
                args.account_id, args.task, args.request_key, _write,
                max_snapshots=args.max_snapshots, timeout=options.timeout,
            )
    return 0


def _read_manifest(location: str, *, follow: bool):
    if location == "-":
        raw = getattr(sys.stdin, "buffer", sys.stdin).read(65537)
    else:
        with Path(location).open("rb") as source:
            raw = source.read(65537)
    if isinstance(raw, str):
        raw = raw.encode("utf-8")
    if len(raw) > 65536:
        raise _Usage("Read manifest too large")
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise _Usage("Duplicate manifest member")
            result[key] = value
        return result
    def constant(_):
        raise _Usage("JSON constant rejected")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=constant)
    pending = [(value, 0)]
    nodes = 0
    while pending:
        item, depth = pending.pop()
        nodes += 1
        if depth > 16 or nodes > 8192:
            raise _Usage("Manifest structure bound exceeded")
        if type(item) is dict:
            pending.extend((part, depth + 1) for pair in item.items() for part in pair)
        elif type(item) is list:
            pending.extend((part, depth + 1) for part in item)
    if (type(value) is not dict or set(value) != {"version", "reads"}
            or type(value["version"]) is not int or value["version"] != 1
            or type(value["reads"]) is not list or len(value["reads"]) > 128):
        raise _Usage("Invalid read manifest")
    operations = []
    for item in value["reads"]:
        if (type(item) is not dict or set(item) != {"operation_id", "path_parameters"}
                or type(item["operation_id"]) is not str
                or item["operation_id"] not in _READ_OPERATIONS
                or (follow and item["operation_id"] == "check_connection")
                or type(item["path_parameters"]) is not dict):
            raise _Usage("Invalid read manifest member")
        operations.append(prepare_operation(item["operation_id"], path_parameters=item["path_parameters"]))
    return tuple(operations)


def _read_category(error: CalderClientError) -> str:
    for kind, category in ((CalderPollingTimeout, "observation_deadline"),
                           (CalderAuthenticationError, "authentication"),
                           (CalderPermissionError, "permission"),
                           (CalderRateLimitError, "rate_limit"),
                           (CalderTimeoutError, "timeout"),
                           (CalderTransportError, "transport"),
                           (CalderResponseError, "response"),
                           (CalderStatusError, "status")):
        if isinstance(error, kind):
            return category
    return "client"


def _read_record(outcome, selection, number=None):
    value = outcome.value
    ok = isinstance(value, ExecutionResult)
    status = value.status_code if ok else value.status
    row = {"kind": "read" if number is None else "sample", "index": outcome.index,
           "attempted": outcome.attempted, "ok": ok,
           "status_code": status if type(status) is int else None}
    elapsed = value.elapsed_seconds
    if type(elapsed) in (int, float) and math.isfinite(elapsed) and elapsed >= 0:
        row["elapsed_seconds"] = elapsed
    if number is not None:
        row["number"] = number
    if not ok:
        row["error"] = _read_category(value)
    elif selection is not None:
        try:
            values = selection.project(value)
        except ReadValueSelectionError:
            row["selection_error"] = "selection"
        else:
            row["values"] = [{"selector_index": index, "present": item.present,
                              **({"value": item.value} if item.present else {})}
                             for index, item in enumerate(values)]
    return row


def _readset(args: argparse.Namespace) -> int:
    operations = _read_manifest(args.input, follow=args.command == "follow")
    if args.command == "check-reads":
        _write({"valid": True, "count": len(operations)})
        return 0
    _positive_count(args.concurrency)
    _positive(args.timeout, "group timeout")
    options = RequestOptions(args.request_timeout, args.max_response_bytes)
    selection = None
    if args.select is not None:
        selection = _Selection(args.select, args.max_value_bytes, args.max_total_bytes)
    elif args.max_value_bytes is not None or args.max_total_bytes is not None:
        raise _Usage("Selection budgets require selectors")
    if args.command == "follow":
        _positive(args.interval, "read interval")
        _positive_count(args.max_samples)
    counts = {"delivered": 0, "succeeded": 0, "failed": 0, "unstarted": 0}
    reason = "complete"
    def emit(outcome, number=None):
        row = _read_record(outcome, selection, number)
        _write(row)
        counts["delivered"] += 1
        counts["succeeded" if row["ok"] and "selection_error" not in row else "failed"] += 1
        if not outcome.attempted:
            counts["unstarted"] += 1
    if operations:
        endpoint = os.environ.get("CALDER_ENDPOINT")
        bearer = os.environ.get("CALDER_BEARER_TOKEN")
        if not endpoint or not bearer:
            raise _Usage("Online configuration missing")
        with CalderSyncClient(endpoint, bearer) as client:
            if args.command == "collect":
                outcomes = client.collect_reads(operations, concurrency=args.concurrency,
                                                timeout=args.timeout, options=options)
                for outcome in outcomes:
                    emit(outcome)
                if any(isinstance(outcome.value, CalderPollingTimeout) for outcome in outcomes):
                    reason = "deadline"
            else:
                try:
                    with client.monitor_reads(operations, done=lambda *_: False, interval=args.interval,
                                              concurrency=args.concurrency, timeout=args.timeout,
                                              max_samples=args.max_samples, options=options) as samples:
                        for sample in samples:
                            emit(sample.outcome, sample.number)
                except CalderPollingTimeout:
                    reason = "deadline"
                else:
                    if counts["delivered"] == args.max_samples:
                        reason = "sample_cap"
    _write({"kind": "summary", "reason": reason, **counts})
    return 4 if reason == "deadline" else 3 if counts["failed"] else 0


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = _parser().parse_args(argv)
        if args.command in ("check-reads", "collect", "follow"):
            return _readset(args)
        if args.command in ("validate", "prepare"):
            return _offline(args)
        return _online(args)
    except SystemExit as result:
        return int(result.code or 0)
    except BrokenPipeError:
        return 0
    except KeyboardInterrupt:
        return 130
    except (CalderTimeoutError, CalderPollingTimeout):
        return _error("timeout", "Observation or execution timed out", 4)
    except (CalderClientError, RuntimeError):
        return _error("remote", "Calder operation failed", 3)
    except (ValueError, TypeError, OSError, UnicodeError, RecursionError):
        return _error("input", "Invalid input or command configuration", 2)


if __name__ == "__main__":
    raise SystemExit(main())
