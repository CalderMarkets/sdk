"""Public timed annotations preserve strings and omission."""
from typing import get_type_hints
from calder_markets.types import LimitTWAPRequest, TimedBody
from calder_markets.serialization import to_wire
from examples.typed_configuration import timed_configuration


def test_timed_required_and_optional_members():
    assert LimitTWAPRequest.__required_keys__ == {"trading_pair", "amount", "price", "slices", "interval_seconds"}
    assert LimitTWAPRequest.__optional_keys__ == {"connector_name", "side"}
    assert get_type_hints(LimitTWAPRequest)["amount"] is str
    assert TimedBody.__required_keys__ == {"request_key", "config"}


def test_typed_values_do_not_insert_server_defaults():
    original = timed_configuration()
    wire = to_wire(original)
    assert wire == original and wire is not original
    assert "connector_name" not in wire and "side" not in wire
    assert wire["amount"] == "0.1000"
