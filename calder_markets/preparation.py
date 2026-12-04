"""Offline immutable preparation bound to one recognized public operation."""
from collections.abc import Mapping
from dataclasses import dataclass
import json
from typing import Any
from uuid import UUID

from .serialization import segment
from .types.common import JSONValue, RecoveryBody
from .types.execution import TimedBody
from .validation import _contract, _validate


class Omitted:
    __slots__ = ()

    def __new__(cls) -> "Omitted":
        return OMITTED

    def __repr__(self) -> str:
        return "OMITTED"


OMITTED = object.__new__(Omitted)


def _operations() -> dict[str, dict[str, Any]]:
    return {
        operation["operationId"]: {"method": method.upper(), "path": path, **operation}
        for path, methods in _contract()["paths"].items()
        for method, operation in methods.items()
        if method in ("get", "post", "put", "patch", "delete")
    }


def _operation(operation_id: str) -> dict[str, Any]:
    if not isinstance(operation_id, str) or operation_id not in _operations():
        raise ValueError("Unknown public operation")
    return _operations()[operation_id]


@dataclass(frozen=True, slots=True, init=False, repr=False)
class PreparedOperation:
    _payload: bytes

    def __init__(self) -> None:
        raise TypeError("Use prepare_operation")

    @property
    def operation_id(self) -> str:
        return json.loads(self._payload)["operation_id"]

    @property
    def method(self) -> str:
        return _operation(self.operation_id)["method"]

    def render(self) -> dict[str, Any]:
        return _resolve(json.loads(self._payload))

    def __repr__(self) -> str:
        return f"PreparedOperation(operation_id={self.operation_id!r}, method={self.method!r})"


def _resolve(envelope: dict[str, Any]) -> dict[str, Any]:
    operation_id = envelope["operation_id"]
    operation = _operation(operation_id)
    parameters = operation.get("parameters", [])
    paths = envelope["path_parameters"]
    path_names = {p["name"] for p in parameters if p["in"] == "path"}
    if not isinstance(paths, Mapping) or set(paths) != path_names:
        raise ValueError("Exact operation path parameters required")
    path = operation["path"]
    key_limit = 512
    for name, value in paths.items():
        parameter = next(p for p in parameters if p["in"] == "path" and p["name"] == name)
        if _validate(parameter["schema"], value):
            raise ValueError("Invalid operation path parameter")
        path = path.replace("{" + name + "}", segment(value, 256 if name == "account_id" else key_limit))
    query = envelope["query_parameters"]
    allowed_query = {p["name"] for p in parameters if p["in"] == "query"}
    if not isinstance(query, Mapping) or set(query) - allowed_query:
        raise ValueError("Unknown operation query parameter")
    for parameter in parameters:
        if parameter["in"] == "query" and parameter["name"] in query:
            if _validate(parameter["schema"], query[parameter["name"]]):
                raise ValueError("Invalid query structure")
    body = envelope.get("body", OMITTED)
    request = operation.get("requestBody")
    if request is None:
        if body is not OMITTED:
            raise ValueError("Operation has no request body")
    elif body is OMITTED:
        if request.get("required", False):
            raise ValueError("Required operation body missing")
    elif _validate(request["content"]["application/json"]["schema"], body):
        raise ValueError("Invalid operation body structure")
    # Preserve baseline account/key guards even when identities occur in bodies.
    if isinstance(body, dict):
        for name, limit in (("account_id", 256), ("request_key", key_limit)):
            if name in body:
                segment(body[name], limit)
    if operation_id in ("capture_recovery", "attach_recovery", "read_recovery", "stop_recovery"):
        receipt = body["receipt_id"]
        try:
            canonical = str(UUID(receipt)) == receipt
        except (ValueError, TypeError, AttributeError):
            canonical = False
        if not canonical:
            raise ValueError("Canonical recovery reference required")
    rendered = {"operation_id": operation_id, "method": operation["method"],
                "path": path, "query_parameters": dict(query)}
    if body is not OMITTED:
        rendered["body"] = body
    return rendered


def prepare_operation(
    operation_id: str, *, path_parameters: Mapping[str, str],
    query_parameters: Mapping[str, JSONValue] | None = None,
    body: JSONValue | TimedBody | RecoveryBody | Omitted = OMITTED,
) -> PreparedOperation:
    if not isinstance(path_parameters, Mapping) or (query_parameters is not None and not isinstance(query_parameters, Mapping)):
        raise TypeError("Operation parameter mappings required")
    envelope: dict[str, Any] = {"operation_id": operation_id, "path_parameters": dict(path_parameters),
                                "query_parameters": dict(query_parameters) if query_parameters is not None else {}}
    if body is not OMITTED:
        envelope["body"] = body
    _resolve(envelope)
    try:
        payload = json.dumps(envelope, allow_nan=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
    except (ValueError, TypeError, RecursionError):
        raise ValueError("JSON operation inputs required") from None
    prepared = object.__new__(PreparedOperation)
    object.__setattr__(prepared, "_payload", payload)
    return prepared


def _execution_parts(prepared: PreparedOperation) -> dict[str, Any]:
    if type(prepared) is not PreparedOperation:
        raise TypeError("PreparedOperation required")
    # Re-resolve recognized identity/body/query guards at execution, never trust
    # a rendered method/path or a caller-created arbitrary request dictionary.
    return _resolve(json.loads(prepared._payload))
