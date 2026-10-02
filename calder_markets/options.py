"""Options are scoped to one explicit prepared HTTP execution."""
from dataclasses import dataclass
import math


@dataclass(frozen=True)
class RequestOptions:
    timeout: float = 150.0
    max_response_bytes: int | None = None

    def __post_init__(self) -> None:
        _response_limit(self.max_response_bytes)
        try:
            valid = type(self.timeout) in (int, float) and math.isfinite(self.timeout) and self.timeout > 0
        except OverflowError:
            valid = False
        if not valid:
            raise ValueError("Positive finite request timeout required")


def _response_limit(value: int | None) -> None:
    if value is not None and (type(value) is not int or not 1 <= value <= 2**31 - 1):
        raise ValueError("Response byte limit must be an integer from 1 to 2147483647")
