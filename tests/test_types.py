"""Public timed terms preserve strings and require all explicit controls."""
from typing import get_type_hints
from calder_markets.types import PolicyTimed, TimedBody
from calder_markets.serialization import to_wire
from examples.typed_configuration import timed_configuration


def test_timed_required_and_optional_members():
    assert PolicyTimed.__required_keys__ == {"market_ref", "direction", "quantity", "limit_price", "slice_count", "interval_seconds"}
    assert not PolicyTimed.__optional_keys__
    assert get_type_hints(PolicyTimed)["quantity"] is str
    assert TimedBody.__required_keys__ == {"request_key", "configuration"}


def test_typed_values_do_not_insert_server_defaults():
    original = timed_configuration()
    wire = to_wire(original)
    assert wire == original and wire is not original
    assert "connector_name" not in wire and "side" not in wire
    assert wire["quantity"] == "0.1000"
