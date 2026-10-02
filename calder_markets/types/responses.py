"""Original-handle snapshot facts; no account-wide report projections."""
from typing import NotRequired, TypeAlias, TypedDict

from .common import JSONObject, JSONValue

Response: TypeAlias = JSONValue


class ValidationError(TypedDict):
    loc: list[str | int]
    msg: str
    type: str
    ctx: NotRequired[JSONObject]
    input: NotRequired[JSONValue]


class HTTPValidationError(TypedDict, total=False):
    detail: list[ValidationError]


class OrderIntent(TypedDict):
    client_order_id: str
    state: str
    exchange_order_id: str | None


class RequestSnapshot(TypedDict):
    plan: NotRequired[JSONValue]
    mandate_id: str
    executor_id: str
    request_key: str
    state: str
    outcome: JSONObject | None
    reconciliation: JSONObject | None
    executor: NotRequired[JSONObject | None]
    order_intents: NotRequired[list[OrderIntent]]
    policy: NotRequired[JSONObject]
    controller: NotRequired[JSONObject | None]
    coordinator_state: NotRequired[str]
    risk_released: NotRequired[bool]
    source: NotRequired[str]
