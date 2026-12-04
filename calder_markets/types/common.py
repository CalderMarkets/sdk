"""Reusable JSON and original recovery vocabulary."""
from typing import Literal, TypeAlias, TypedDict

JSONScalar: TypeAlias = str | int | float | bool | None
JSONValue: TypeAlias = JSONScalar | list["JSONValue"] | dict[str, "JSONValue"]
JSONObject: TypeAlias = dict[str, JSONValue]
ReadTask: TypeAlias = Literal["ordinary_order", "market_making", "timed"]
StopTask: TypeAlias = Literal["ordinary_order", "timed"]
StreamTask: TypeAlias = Literal["ordinary_order", "market_making"]
RecoveryOperation: TypeAlias = Literal["capture", "attach", "read", "stop"]


class RecoveryBody(TypedDict):
    receipt_id: str
