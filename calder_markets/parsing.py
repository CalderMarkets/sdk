"""Bounded detached validation against the selected public v4 DATA schemas."""
from functools import lru_cache
from importlib.resources import files
import json
from typing import Any, cast

from .errors import CalderParseError
from .preparation import _operation
from .types.common import JSONValue
from .types.responses import RequestSnapshot, StreamReceipt
from .validation import ConfigurationReviewBudget, _inspect


def _checked(raw: JSONValue, schema: dict, profile: str) -> Any:
    if _inspect(schema, raw, ConfigurationReviewBudget()).issues:
        raise CalderParseError(profile, "contract") from None
    try:
        copied = json.loads(json.dumps(raw, allow_nan=False))
    except (ValueError, TypeError, RecursionError):
        pass
    else:
        return copied
    raise CalderParseError(profile, "json_value") from None


def _identity(value: dict, *, account_id: str | None = None, task: str | None = None,
              request_key: str | None = None, operation: str | None = None) -> None:
    for field, expected in (("account_id", account_id), ("task", task),
                            ("request_key", request_key), ("operation", operation)):
        if expected is not None and value.get(field) != expected:
            raise CalderParseError("Receipt", "identity") from None


def parse_operation_response(raw: JSONValue, operation_id: str, *, account_id: str,
                             task: str | None = None, request_key: str | None = None,
                             receipt_id: str | None = None) -> JSONValue:
    schema = _operation(operation_id)["responses"]["200"]["content"]["application/json"]["schema"]
    value = _checked(raw, schema, "Receipt")
    verb = ({"read_request": "read", "stop_request": "stop", "start_timed": "submit"}
            .get(operation_id))
    if operation_id.endswith("_recovery"):
        verb = operation_id.removesuffix("_recovery")
    _identity(value, account_id=account_id, task=task, request_key=request_key, operation=verb)
    if receipt_id is not None:
        result = value["result"]
        actual = result["attachment"]["receipt_id"] if verb == "read" else result["receipt_id"]
        if actual != receipt_id or value["references"].get("receipt_id") != receipt_id:
            raise CalderParseError("Receipt", "identity") from None
    return cast(JSONValue, value)


def parse_request_snapshot(raw: JSONValue) -> RequestSnapshot:
    """Parse an HTTP task receipt; a stream frame has a separate envelope."""
    schema = _operation("read_request")["responses"]["200"]["content"]["application/json"]["schema"]
    return cast(RequestSnapshot, _checked(raw, schema, "RequestSnapshot"))


@lru_cache(maxsize=1)
def _stream_schema() -> dict:
    return json.loads(files("calder_markets").joinpath("stream.json").read_text(encoding="utf-8"))["response"]


def parse_stream_receipt(raw: JSONValue, *, account_id: str | None = None,
                         task: str | None = None, request_key: str | None = None) -> StreamReceipt:
    value = _checked(raw, _stream_schema(), "StreamReceipt")
    _identity(value["request"], account_id=account_id, task=task, request_key=request_key, operation="read")
    return cast(StreamReceipt, value)
