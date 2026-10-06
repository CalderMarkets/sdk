"""Detached structural parsing of the original-handle request snapshot."""
from collections.abc import Callable, Mapping
import math
from typing import cast

from .errors import CalderParseError
from .types.common import JSONValue

from .types.responses import RequestSnapshot

Check = Callable[[JSONValue, str], None]


def _copy_json(value: JSONValue, location: str, active: set[int]) -> JSONValue:
    if value is None or type(value) in (str, bool, int):
        return value
    if type(value) is float:
        if not math.isfinite(value):
            raise CalderParseError(location, "finite_number")
        return value
    if not isinstance(value, (dict, list)):
        raise CalderParseError(location, "json_value")
    identity = id(value)
    if identity in active:
        raise CalderParseError(location, "acyclic_json")
    active.add(identity)
    try:
        if isinstance(value, list):
            return [_copy_json(item, location + "[]", active) for item in value]
        copied: dict[str, JSONValue] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise CalderParseError(location, "string_key")
            # Untrusted property names never enter an error location.
            copied[key] = _copy_json(item, location + ".additional", active)
        return copied
    finally:
        active.remove(identity)


def _string(value: JSONValue, location: str) -> None:
    if not isinstance(value, str):
        raise CalderParseError(location, "string")


def _boolean(value: JSONValue, location: str) -> None:
    if type(value) is not bool:
        raise CalderParseError(location, "boolean")


def _any(value: JSONValue, location: str) -> None:
    # JSON copying already checked opaque values recursively.
    return None


def _nullable(check: Check) -> Check:
    def validate(value: JSONValue, location: str) -> None:
        if value is not None:
            check(value, location)
    return validate


def _array(check: Check) -> Check:
    def validate(value: JSONValue, location: str) -> None:
        if not isinstance(value, list):
            raise CalderParseError(location, "array")
        for item in value:
            check(item, location + "[]")
    return validate


def _object(required: Mapping[str, Check], optional: Mapping[str, Check] | None = None) -> Check:
    def validate(value: JSONValue, location: str) -> None:
        if not isinstance(value, dict):
            raise CalderParseError(location, "object")
        for field, check in required.items():
            if field not in value:
                raise CalderParseError(location + "." + field, "required")
            check(value[field], location + "." + field)
        for field, check in (optional or {}).items():
            if field in value:
                check(value[field], location + "." + field)
    return validate


_text_or_null = _nullable(_string)


_opaque_object = _object({})
_object_or_null = _nullable(_opaque_object)
_intent = _object({
    "client_order_id": _string, "state": _string, "exchange_order_id": _text_or_null,
})
_snapshot = _object({
    "mandate_id": _string, "executor_id": _string, "request_key": _string,
    "state": _string, "outcome": _object_or_null, "reconciliation": _object_or_null,
}, {
    "plan": _any, "executor": _object_or_null, "order_intents": _array(_intent),
    "policy": _opaque_object, "controller": _object_or_null,
    "coordinator_state": _string, "risk_released": _boolean, "source": _string,
})
def _parse(raw: JSONValue, check: Check, profile: str) -> JSONValue:
    try:
        copied = _copy_json(raw, profile, set())
    except RecursionError:
        pass
    else:
        check(copied, profile)
        return copied
    # Do not retain an interpreter exception's raw argument frames as context.
    raise CalderParseError(profile, "json_depth")


def parse_request_snapshot(raw: JSONValue) -> RequestSnapshot:
    """Copy the common snapshot and whichever optional branches are present."""
    return cast(RequestSnapshot, _parse(raw, _snapshot, "RequestSnapshot"))
