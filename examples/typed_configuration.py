"""Explicit synthetic typed terms; applications supply their own financial values."""
import json
from typing import Any
from calder_markets import to_wire
from calder_markets.types import LimitTWAPRequest


def timed_configuration() -> LimitTWAPRequest:
    return {'trading_pair':'SOL-USD', 'amount':'0.1000', 'price':'100.0000', 'slices':2, 'interval_seconds':10}


def main() -> None:
    print(json.dumps(to_wire(timed_configuration()), indent=2))

if __name__ == '__main__':
    main()
