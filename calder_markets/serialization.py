"""JSON structural copying, with no financial conversion or server validation."""
from collections.abc import Mapping
import math
import re
from typing import Any


def segment(value: str, limit: int = 512) -> str:
    """Retain the baseline identity alphabet and bounded path length."""
    if (not isinstance(value, str) or len(value) > limit
            or not re.fullmatch(r"[A-Za-z0-9_.-]+", value) or value in (".", "..")):
        raise ValueError("Invalid path identity")
    return value


def to_wire(value: Any) -> Any:
    """Copy JSON containers without dropping nulls or inserting defaults.

    TypedDict instances are ordinary dictionaries. Strings (including decimal
    strings), integers and booleans retain their original value. This helper
    rejects non-JSON objects rather than coercing Decimal, UUID or datetimes.
    Paths in errors deliberately omit input keys and values.
    """
    active: set[int] = set()

    def copy(item: Any) -> Any:
        if item is None or isinstance(item, (str, bool, int)):
            return item
        if isinstance(item, float):
            if not math.isfinite(item):
                raise ValueError("Non-finite JSON number")
            return item
        if not isinstance(item, (Mapping, list, tuple)):
            raise TypeError("Expected JSON-compatible configuration")
        marker = id(item)
        if marker in active:
            raise ValueError("Cyclic JSON configuration")
        active.add(marker)
        try:
            if isinstance(item, Mapping):
                result = {}
                for key, child in item.items():
                    if not isinstance(key, str):
                        raise TypeError("Expected string JSON object keys")
                    result[key] = copy(child)
                return result
            return [copy(child) for child in item]
        finally:
            active.remove(marker)

    return copy(value)
