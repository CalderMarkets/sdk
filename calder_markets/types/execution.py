"""Selected public timed policy; financial strings are never normalized."""
from typing import Literal, TypedDict


class MarketRef(TypedDict):
    symbol: str


class PolicyTimed(TypedDict):
    direction: Literal["buy"]
    quantity: str
    limit_price: str
    slice_count: int
    interval_seconds: int
    market_ref: MarketRef


class TimedBody(TypedDict):
    request_key: str
    configuration: PolicyTimed
