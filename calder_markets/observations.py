"""Local bounded change summaries over the existing request snapshot profile."""
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from dataclasses import dataclass
import json
from typing import TYPE_CHECKING, Literal, TypeAlias, cast

from .consumers import _correlate_snapshot, consume_request_snapshots
from .snapshots import SnapshotReader, iter_request_snapshots
from .serialization import segment
from .traversal import _positive_count
from .polling import _Deadline
from .types.common import JSONValue, StreamTask
from .types.responses import StreamTaskResponse

if TYPE_CHECKING:
    from .client import CalderClient

SnapshotField: TypeAlias = Literal[
    "submission", "intent", "worker", "settlement", "stop", "coordination",
    "observations", "references", "projection_issues",
]
# Only these root paths are defined by StreamTaskResponse. Opaque nested objects
# can be selected as whole values, not promoted into new wire contracts.
SnapshotPath: TypeAlias = tuple[SnapshotField]
_FIELDS = frozenset({"submission", "intent", "worker", "settlement", "stop", "coordination",
                     "observations", "references", "projection_issues"})


class ObservationLimit(ValueError):
    def __init__(self) -> None:
        super().__init__("Local request observation budget exceeded")


@dataclass(frozen=True, slots=True)
class ObservationBudget:
    max_bytes: int = 65536
    max_depth: int = 16
    max_nodes: int = 4096
    max_changes: int = 9

    def __post_init__(self) -> None:
        for value, cap in ((self.max_bytes, 2**20), (self.max_depth, 32),
                           (self.max_nodes, 10000), (self.max_changes, len(_FIELDS))):
            if type(value) is not int or not 1 <= value <= cap:
                raise ValueError("Invalid local observation budget")


@dataclass(frozen=True, slots=True, repr=False)
class ObservedValue:
    present: bool
    _encoded: bytes

    @property
    def value(self) -> JSONValue:
        """Every access decodes a detached value; consult presence for absence."""
        return cast(JSONValue, json.loads(self._encoded)) if self.present else None

    def __repr__(self) -> str:
        return f"ObservedValue(present={self.present!r})"


@dataclass(frozen=True, slots=True)
class FieldChange:
    path: SnapshotPath
    before: ObservedValue
    after: ObservedValue


@dataclass(frozen=True, slots=True)
class RequestChange:
    account_id: str
    task: StreamTask
    request_key: str
    sample_index: int
    initial: bool
    changes: tuple[FieldChange, ...]


def _paths(paths: Sequence[SnapshotPath]) -> tuple[SnapshotPath, ...]:
    if not isinstance(paths, (tuple, list)) or not 1 <= len(paths) <= len(_FIELDS):
        raise ValueError("Explicit bounded snapshot paths required")
    selected: list[SnapshotPath] = []
    for path in paths:
        if (not isinstance(path, tuple) or len(path) != 1
                or not isinstance(path[0], str) or path[0] not in _FIELDS or path in selected):
            raise ValueError("Distinct declared snapshot root paths required")
        selected.append(path)
    return tuple(selected)


class _Changes:
    def __init__(self, account_id: str, task: StreamTask, request_key: str, paths: Sequence[SnapshotPath], budget: ObservationBudget):
        segment(account_id, 256)
        segment(request_key)
        if task not in ("ordinary_order", "market_making"):
            raise ValueError("Explicit supported stream task required")
        self.account_id, self.task = account_id, task
        if type(budget) is not ObservationBudget:
            raise TypeError("ObservationBudget required")
        self.request_key = request_key
        self.paths = _paths(paths)
        self.budget = budget
        self.previous: tuple[ObservedValue, ...] | None = None
        self.index = 0

    def project(self, snapshot: StreamTaskResponse) -> tuple[ObservedValue, ...]:
        retained = 0
        nodes = 0

        def check(value: JSONValue, depth: int) -> None:
            nonlocal nodes, retained
            nodes += 1
            if depth > self.budget.max_depth or nodes > self.budget.max_nodes:
                raise ObservationLimit()
            # Reject huge strings/keys before encoding the full selection. The
            # final byte count below includes escapes, punctuation and numbers.
            if isinstance(value, str):
                retained += len(value)
            elif isinstance(value, list):
                for item in value:
                    check(item, depth + 1)
            elif isinstance(value, dict):
                for key, item in value.items():
                    retained += len(key)
                    if retained > self.budget.max_bytes:
                        raise ObservationLimit()
                    check(item, depth + 1)
            if retained > self.budget.max_bytes:
                raise ObservationLimit()

        values: list[ObservedValue] = []
        size = 0
        for (name,) in self.paths:
            present = name in snapshot
            value = cast(dict[str, JSONValue], snapshot)[name] if present else None
            check(value, 0)
            # Canonical JSON distinguishes booleans, integers, strings and null;
            # map insertion order alone does not create a local change.
            encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
            size += len(encoded) + len(name) + 1
            if size > self.budget.max_bytes:
                raise ObservationLimit()
            values.append(ObservedValue(present, encoded if present else b""))
        return tuple(values)

    def observe(self, snapshot: StreamTaskResponse) -> RequestChange | None:
        _correlate_snapshot(snapshot, self.account_id, self.task, self.request_key)
        current = self.project(snapshot)
        changes: list[FieldChange] = []
        for index, (path, after) in enumerate(zip(self.paths, current)):
            before = self.previous[index] if self.previous is not None else ObservedValue(False, b"")
            if before != after:
                if len(changes) >= self.budget.max_changes:
                    raise ObservationLimit()
                changes.append(FieldChange(path, before, after))
        self.index += 1
        initial = self.previous is None
        self.previous = current
        if not changes:
            return None
        return RequestChange(self.account_id, self.task, self.request_key, self.index, initial, tuple(changes))


async def iter_request_changes(
    stream: SnapshotReader, *, account_id: str, task: StreamTask, request_key: str, paths: Sequence[SnapshotPath],
    max_snapshots: int, timeout: float, budget: ObservationBudget = ObservationBudget(),
) -> AsyncGenerator[RequestChange, None]:
    """Pull from a caller-owned stream, retaining only one bounded projection.

    Sample indices are local; no server event/replay/terminal-state semantics.
    Caller must close the generator and its stream context when stopping early.
    Budget applies after existing parsing, not HTTP/frame allocation or CPU.
    Consumer time counts against the next read; no timer spans a yield.
    """
    tracker = _Changes(account_id, task, request_key, paths, budget)
    _positive_count(max_snapshots)
    deadline = _Deadline(timeout)
    iterator = iter_request_snapshots(stream, max_snapshots=max_snapshots, timeout=deadline.remaining())
    try:
        async for snapshot in iterator:
            change = tracker.observe(snapshot)
            deadline.remaining()
            if change is not None:
                yield change
    finally:
        await iterator.aclose()


async def consume_request_changes(
    client: "CalderClient", account_id: str, task: StreamTask, request_key: str,
    callback: Callable[[RequestChange], Awaitable[None]], *, paths: Sequence[SnapshotPath],
    max_snapshots: int, timeout: float, budget: ObservationBudget = ObservationBudget(),
) -> int:
    """Own one stream through the existing serial consumer; return callback count.

    All samples count toward max_snapshots, including unchanged samples.
    Callback failure, cancellation and deadline cleanup use snapshot ownership.
    """
    tracker = _Changes(account_id, task, request_key, paths, budget)
    if not callable(callback):
        raise TypeError("Request change callback required")
    delivered = 0

    async def consume(snapshot: StreamTaskResponse) -> None:
        nonlocal delivered
        change = tracker.observe(snapshot)
        if change is not None:
            await callback(change)
            delivered += 1

    await consume_request_snapshots(client, account_id, task, request_key, consume,
                                    max_snapshots=max_snapshots, timeout=timeout)
    return delivered
