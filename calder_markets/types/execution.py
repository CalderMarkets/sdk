"""Execution request shapes; decimal quantities deliberately remain strings."""
from typing import NotRequired, TypedDict


class LimitTWAPRequest(TypedDict):
    trading_pair: str
    amount: str
    price: str
    slices: int
    interval_seconds: int
    connector_name: NotRequired[str]
    side: NotRequired[int]


class TimedBody(TypedDict):
    request_key: str
    config: LimitTWAPRequest
