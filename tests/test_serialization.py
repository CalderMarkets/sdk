"""Wire identity, precision and omission survive structural serialization."""
from decimal import Decimal
from types import MappingProxyType
from uuid import UUID
import json

import pytest

from calder_markets import to_wire
from calder_markets.serialization import segment


@pytest.mark.parametrize("value", [
    None, True, False, 0, -1, 10**60, 0.125, "", "0001.230000", "1e-20",
    "request.key-1", {"null": None, "absent-other-key": False},
])
def test_json_values_keep_exact_wire_representation(value):
    encoded = to_wire(value)
    assert encoded == value
    assert json.dumps(encoded) == json.dumps(value)


def test_copy_detaches_containers_but_does_not_drop_nulls():
    value = {"prices": ["123.0001", "124.0000"], "stop_loss": None, "options": {"enabled": False}}
    encoded = to_wire(value)
    assert encoded == value
    assert encoded is not value
    assert encoded["prices"] is not value["prices"]
    assert encoded["options"] is not value["options"]
    encoded["prices"].append("125.0")
    encoded["options"]["enabled"] = True
    assert value["prices"] == ["123.0001", "124.0000"]
    assert value["options"] == {"enabled": False}
    assert "stop_loss" in encoded and encoded["stop_loss"] is None
    assert "take_profit" not in encoded


def test_shared_noncyclic_reference_can_appear_twice():
    shared = {"price": "123.4500"}
    copied = to_wire([shared, shared])
    assert copied == [shared, shared]
    assert copied[0] is not copied[1]
    assert copied[0] is not shared


@pytest.mark.parametrize("shape", ["list", "dict", "indirect"])
def test_cycles_raise_value_free_error(shape):
    data = [] if shape == "list" else {}
    if shape == "list":
        data.append(data)
    elif shape == "dict":
        data["secret-key"] = data
    else:
        data["secret-key"] = [data]
    with pytest.raises(ValueError) as caught:
        to_wire(data)
    assert "secret-key" not in str(caught.value)


@pytest.mark.parametrize("value", [
    Decimal("1.0000"), UUID("f59c8d78-d91e-4f13-91ae-e87f36adf136"),
    {"amount": Decimal("0.01")}, {1: "not-a-string-key"}, {"a", "b"}, object(),
])
def test_no_implicit_conversion_of_nonjson_objects(value):
    with pytest.raises(TypeError):
        to_wire(value)


@pytest.mark.parametrize("number", [float("nan"), float("inf"), -float("inf")])
def test_nonfinite_numbers_are_not_json(number):
    with pytest.raises(ValueError):
        to_wire({"number": number})


def test_readonly_mapping_and_tuple_are_structurally_serialized():
    payload = MappingProxyType({"prices": ("1.00", "2.00"), "stop_loss": None})
    assert to_wire(payload) == {"prices": ["1.00", "2.00"], "stop_loss": None}


@pytest.mark.parametrize("identity", ["abc", "_key-1.2", "A" * 512])
def test_baseline_path_alphabet(identity):
    assert segment(identity) == identity


@pytest.mark.parametrize("identity", [
    "", ".", "..", "a/b", "a?b", "a#b", "a%2fb", "a\\b", "a b", "é", None, True,
    "a" * 513,
])
def test_path_identity_rejected_without_echo(identity):
    with pytest.raises(ValueError, match="^Invalid path identity$"):
        segment(identity)


def test_account_limit_is_not_request_limit():
    assert segment("a" * 256, 256) == "a" * 256
    with pytest.raises(ValueError):
        segment("a" * 257, 256)
    assert segment("r" * 512) == "r" * 512
