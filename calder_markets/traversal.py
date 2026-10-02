"""Finite sample-count guard shared by snapshot consumers."""

def _positive_count(value: int) -> None:
    if type(value) is not int or value <= 0:
        raise ValueError("Positive integer sample bound required")
