"""Offline structural boundaries: public contract, not financial policy."""
from dataclasses import FrozenInstanceError
import json
from pathlib import Path

import pytest

from calder_markets import ValidationIssue, validate_configuration
from calder_markets import validation


@pytest.mark.parametrize("value,kind,valid", [
    (True, "integer", False), (False, "number", False), (1, "number", True),
    (1.0, "integer", False), (None, "null", True), ("0.0100", "string", True),
    ([], "object", False), ({}, "array", False), (float("nan"), "number", False),
])
def test_types_are_json_types_without_coercion(value, kind, valid):
    assert (validation._validate({"type": kind}, value) == ()) is valid


def test_issue_is_frozen_and_unknown_field_is_value_free():
    issues = validate_configuration("RecoveryBody", {"receipt_id": "00000000-0000-0000-0000-000000000001", "credential-secret": "secret-value"})
    assert issues == (ValidationIssue(("*",), "additional_property"),)
    assert "secret" not in repr(issues)
    with pytest.raises(FrozenInstanceError):
        issues[0].code = "changed"


def test_missing_null_and_ignored_constraints_do_not_insert_defaults():
    schema = {"type": "object", "required": ["amount"], "properties": {
        "amount": {"type": "string", "default": "1", "pattern": "^[0-9.]+$", "minLength": 1},
        "optional": {"anyOf": [{"type": "string"}, {"type": "null"}]},
    }}
    assert validation._validate(schema, {}) == (ValidationIssue(("amount",), "required"),)
    value = {"amount": "0.0100", "optional": None}
    assert not validation._validate(schema, value)
    assert value == {"amount": "0.0100", "optional": None}
    assert validation._validate(schema, {"amount": None}) == (ValidationIssue(("amount",), "type"),)


@pytest.mark.parametrize("schema", [
    {"$ref": "https://schema.invalid/private"}, {"$ref": "#/components/schemas/Missing"},
    {"$dynamicRef": "#node"},
    {"properties": {"unused": {"unrecognized": True}}},
    {"anyOf": [{"type": "string"}, {"unexpected": "ignored-branch"}]},
    {"items": False}, {"type": ["unknown", "null"]}, {"anyOf": []},
])
def test_unsupported_schema_even_in_unvisited_branch_fails(schema):
    assert validation._validate(schema, "x") == (ValidationIssue((), "unsupported_schema"),)


def test_public_contract_resource_is_exact_and_all_surviving_shapes_are_supported():
    resource = validation._contract()
    source = json.loads((Path(__file__).parents[1] / "contracts/openapi.json").read_text())
    assert resource == source
    assert len(resource["components"]["schemas"]) >= 5
    for name in validation._schemas():
        assert all(issue.code != "unsupported_schema" for issue in validate_configuration(name, {})), name
    for unknown in ("", "Missing", "../private"):
        with pytest.raises(ValueError, match="Unknown public schema"):
            validate_configuration(unknown, {})


def test_additional_properties_follow_contract_and_mask_unknown_keys():
    assert not validation._validate({"type": "object"}, {"extension": {"amount": "1"}})
    schema = {"type": "object", "additionalProperties": {"type": "integer"}}
    assert validation._validate(schema, {"private-key-name": "not-int"}) == (ValidationIssue(("*",), "type"),)
    assert not validation._validate(schema, {"extension": 3})


def test_recursive_and_large_inputs_fail_explicitly_not_validated_truncation():
    cyclic = []
    cyclic.append(cyclic)
    assert validation._validate({}, cyclic) == (ValidationIssue((), "json_type"),)
    value = "leaf"
    for _ in range(70):
        value = [value]
    assert validation._validate({}, value) == (ValidationIssue((), "validation_limit"),)
    schema = {"type": "array", "items": {"type": "integer"}}
    assert validation._validate(schema, ["bad"] * 101) == (ValidationIssue((), "validation_limit"),)
    assert validation._validate({}, list(range(10001))) == (ValidationIssue((), "validation_limit"),)


def test_nested_ref_array_anyof_enum_const_and_bool_separation():
    schema = {"type": "array", "items": {"anyOf": [
        {"$ref": "#/components/schemas/RecoveryBody"}, {"type": "integer", "enum": [1, 2]},
    ]}}
    assert not validation._validate(schema, [{"receipt_id": "00000000-0000-0000-0000-000000000001"}, 2])
    assert validation._validate(schema, [True]) == (ValidationIssue((0,), "any_of"),)
    assert validation._validate({"const": 1}, True) == (ValidationIssue((), "const"),)
    assert validation._validate({"enum": [True]}, 1) == (ValidationIssue((), "enum"),)
