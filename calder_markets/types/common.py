"""Reusable JSON and original recovery vocabulary."""
from typing import Literal, TypeAlias, TypedDict

JSONScalar: TypeAlias = str | int | float | bool | None
JSONValue: TypeAlias = JSONScalar | list["JSONValue"] | dict[str, "JSONValue"]
JSONObject: TypeAlias = dict[str, JSONValue]
Side: TypeAlias = Literal[1, 2]


class RecoveryBody(TypedDict):
    receipt_id: str
