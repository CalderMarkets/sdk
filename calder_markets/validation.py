"""Finite structural validation for the retained operation schemas.

This authority never applies defaults, coercion or financial constraints.
"""
from __future__ import annotations
from dataclasses import dataclass
from functools import lru_cache
from importlib.resources import files
import json
import math
from typing import Any

from .types.common import JSONValue


@dataclass(frozen=True, slots=True)
class ValidationIssue:
    path: tuple[str | int, ...]
    code: str


@dataclass(frozen=True, slots=True)
class ConfigurationReviewBudget:
    max_nodes: int = 10000
    max_depth: int = 64
    max_issues: int = 100

    def __post_init__(self) -> None:
        for value, ceiling in ((self.max_nodes, 10000), (self.max_depth, 64),
                               (self.max_issues, 100)):
            if type(value) is not int or not 1 <= value <= ceiling:
                raise ValueError('Positive bounded structural review budget required')


@lru_cache(maxsize=1)
def _contract() -> dict[str, Any]:
    return json.loads(files('calder_markets').joinpath('openapi.json').read_text(encoding='utf-8'))


def _schemas() -> dict[str, Any]:
    return _contract()['components']['schemas']


_IGNORED = frozenset({'title', 'description', 'default', 'minimum', 'maximum', 'exclusiveMinimum',
                      'exclusiveMaximum', 'minLength', 'maxLength', 'pattern', 'minItems', 'maxItems', 'format'})
_STRUCTURAL = frozenset({'$ref', 'type', 'properties', 'required', 'additionalProperties', 'items',
                         'enum', 'const', 'anyOf', 'oneOf', 'discriminator'})
_TYPES = frozenset({'object', 'array', 'string', 'integer', 'number', 'boolean', 'null'})


class _BoundExceeded(Exception):
    pass


class _Walker:
    def __init__(self, budget: ConfigurationReviewBudget = ConfigurationReviewBudget()) -> None:
        self.budget = budget
        self.nodes = 0
        self.issues: list[ValidationIssue] = []

    def step(self, depth: int) -> None:
        self.nodes += 1
        if depth > self.budget.max_depth or self.nodes > self.budget.max_nodes:
            raise _BoundExceeded()


    def issue(self, path: tuple[str | int, ...], code: str) -> None:
        if len(self.issues) >= self.budget.max_issues:
            raise _BoundExceeded()
        self.issues.append(ValidationIssue(path, code))


    def schema(self, schema: Any, depth: int = 0, refs: frozenset[str] = frozenset()) -> None:
        self.step(depth)
        if not isinstance(schema, dict) or set(schema) - _IGNORED - _STRUCTURAL:
            raise ValueError('Unsupported schema')
        if '$ref' in schema:
            ref = schema['$ref']
            target = _reference(ref)
            if ref in refs:
                raise ValueError('Recursive structural schema')
            self.schema(target, depth + 1, refs | {ref})
        if 'type' in schema and schema['type'] not in _TYPES:
            raise ValueError('Unsupported schema')
        properties, required = schema.get('properties', {}), schema.get('required', [])
        if (not isinstance(properties, dict) or not all(type(k) is str for k in properties)
                or not isinstance(required, list) or not all(type(k) is str for k in required)):
            raise ValueError('Unsupported schema')
        for child in properties.values():
            self.schema(child, depth + 1, refs)
        if 'items' in schema:
            self.schema(schema['items'], depth + 1, refs)
        extra = schema.get('additionalProperties', True)
        if type(extra) is not bool:
            self.schema(extra, depth + 1, refs)
        for key in ('anyOf', 'oneOf'):
            if key not in schema:
                continue
            branches = schema[key]
            if not isinstance(branches, list) or not branches:
                raise ValueError('Unsupported schema')
            for branch in branches:
                self.schema(branch, depth + 1, refs)
            if key == 'oneOf':
                self._discriminator(schema)
        if 'discriminator' in schema and 'oneOf' not in schema:
            raise ValueError('Unsupported discriminator')
        if 'enum' in schema and not isinstance(schema['enum'], list):
            raise ValueError('Unsupported schema')

    def _discriminator(self, schema: dict) -> tuple[str, dict[str, str]]:
        tag = schema.get('discriminator')
        if not isinstance(tag, dict) or set(tag) != {'propertyName', 'mapping'}:
            raise ValueError('Explicit discriminator required')
        name, mapping = tag['propertyName'], tag['mapping']
        if not isinstance(name, str) or not name or not isinstance(mapping, dict) or not mapping:
            raise ValueError('Unsupported discriminator')
        branches = schema['oneOf']
        refs = [b.get('$ref') for b in branches]
        if len(refs) < 2 or len(refs) != len(set(refs)) or any(not isinstance(r, str) for r in refs):
            raise ValueError('Distinct referenced discriminator arms required')
        expected: dict[str, str] = {}
        for ref in refs:
            target = _reference(ref)
            member = target.get('properties', {}).get(name, {})
            labels = [member['const']] if 'const' in member else member.get('enum', [])
            if name not in target.get('required', []) or not labels or any(type(v) is not str for v in labels):
                raise ValueError('Required literal discriminator expected')
            for label in labels:
                if label in expected:
                    raise ValueError('Ambiguous discriminator')
                expected[label] = ref
        if expected != mapping:
            raise ValueError('Discriminator mapping differs from branches')
        return name, mapping

    def json(self, value: Any, depth: int = 0, active: frozenset[int] = frozenset()) -> bool:
        self.step(depth)
        if value is None or type(value) in (str, int, bool):
            return True
        if type(value) is float:
            return math.isfinite(value)
        if type(value) not in (dict, list) or id(value) in active:
            return False
        active = active | {id(value)}
        if isinstance(value, dict):
            return all(type(k) is str and self.json(v, depth + 1, active) for k, v in value.items())
        return all(self.json(v, depth + 1, active) for v in value)

    def branches(self, schema: dict, value: Any, path: tuple[str | int, ...], depth: int) -> None:
        key = 'oneOf' if 'oneOf' in schema else 'anyOf'
        tag, mapping = self._discriminator(schema) if key == 'oneOf' else (None, {})
        label = value.get(tag) if isinstance(value, dict) and tag is not None else None
        selected_ref = mapping.get(label) if type(label) is str else None
        if tag is not None:
            if selected_ref is None:
                self.issue(path + (tag,), 'required' if isinstance(value, dict) and tag not in value else 'discriminator')
        start = len(self.issues)
        successes = []
        for branch in schema[key]:
            self.check(branch, value, path, depth + 1)
            if len(self.issues) == start:
                successes.append(branch)
                if key == 'anyOf':
                    break
            del self.issues[start:]
        if successes and (key == 'anyOf' or len(successes) == 1):
            return
        if selected_ref is not None:
            self.check({'$ref': selected_ref}, value, path, depth + 1)
        self.issue(path, 'one_of' if key == 'oneOf' else 'any_of')

    def check(self, schema: dict[str, Any], value: Any, path: tuple[str | int, ...] = (), depth: int = 0) -> None:
        self.step(depth)
        if '$ref' in schema:
            self.check(_reference(schema['$ref']), value, path, depth + 1)
        if 'anyOf' in schema or 'oneOf' in schema:
            self.branches(schema, value, path, depth)
            return
        kind = schema.get('type')
        matches = {'object': type(value) is dict, 'array': type(value) is list,
                   'string': type(value) is str, 'boolean': type(value) is bool,
                   'integer': type(value) is int, 'number': type(value) in (int, float), 'null': value is None}
        if kind is not None and not matches[kind]:
            self.issue(path, 'type')
            return
        if 'const' in schema and not _equal(value, schema['const']):
            self.issue(path, 'const')
        if 'enum' in schema and not any(_equal(value, item) for item in schema['enum']):
            self.issue(path, 'enum')
        if isinstance(value, dict) and '$ref' not in schema:
            properties, required = schema.get('properties', {}), schema.get('required', [])
            for name in required:
                if name not in value:
                    self.issue(path + (name,), 'required')
            for name, item in value.items():
                if name in properties:
                    self.check(properties[name], item, path + (name,), depth + 1)
                else:
                    additional = schema.get('additionalProperties', True)
                    if additional is False:
                        self.issue(path + ('*',), 'additional_property')
                    elif isinstance(additional, dict):
                        self.check(additional, item, path + ('*',), depth + 1)
        if isinstance(value, list) and '$ref' not in schema and 'items' in schema:
            for index, item in enumerate(value):
                self.check(schema.get('items', {}), item, path + (index,), depth + 1)


def _equal(left: Any, right: Any) -> bool:
    return False if isinstance(left, bool) != isinstance(right, bool) else left == right


def _reference(ref: Any) -> dict[str, Any]:
    prefix = '#/components/schemas/'
    if not isinstance(ref, str) or not ref.startswith(prefix):
        raise ValueError('Unsupported schema')
    schemas = _schemas()
    name = ref[len(prefix):]
    if name not in schemas:
        raise ValueError('Unsupported schema')
    return schemas[name]


def _inspect(schema: dict, value: JSONValue, budget: ConfigurationReviewBudget) -> _Walker:
    walker = _Walker(budget)
    try:
        walker.schema(schema)
        if not walker.json(value):
            walker.issue((), 'json_type')
        else:
            walker.check(schema, value)
    except _BoundExceeded:
        walker.issues = [ValidationIssue((), 'validation_limit')]
    except (ValueError, TypeError, KeyError, RecursionError):
        walker.issues = [ValidationIssue((), 'unsupported_schema')]
    return walker


def _validate(schema: dict[str, Any], value: JSONValue) -> tuple[ValidationIssue, ...]:
    return tuple(_inspect(schema, value, ConfigurationReviewBudget()).issues)


def validate_configuration(schema_name: str, value: JSONValue) -> tuple[ValidationIssue, ...]:
    schemas = _schemas()
    if not isinstance(schema_name, str) or schema_name not in schemas:
        raise ValueError('Unknown public schema')
    return _validate(schemas[schema_name], value)
