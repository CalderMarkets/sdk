"""A bounded pull adapter over the existing caller-owned snapshot receiver."""
from collections.abc import AsyncGenerator
from typing import Protocol

from .parsing import parse_request_snapshot
from .polling import _Deadline
from .traversal import _positive_count
from .types.common import JSONValue
from .types.responses import RequestSnapshot


class SnapshotReader(Protocol):
    async def receive(self) -> JSONValue: ...


async def iter_request_snapshots(
    stream: SnapshotReader,
    *,
    max_snapshots: int,
    timeout: float,
) -> AsyncGenerator[RequestSnapshot, None]:
    """Read one snapshot per demand, with no new stream engine or end event.

    Reaching the sample count ends normally, including late resumption. Other
    stream/parse failures propagate; the caller's context owns explicit close.
    Elapsed consumer time counts toward the next read's deadline, but no timeout
    cancellation scope remains active while the consumer processes a snapshot.
    """
    _positive_count(max_snapshots)
    deadline = _Deadline(timeout)
    for _ in range(max_snapshots):
        raw = await deadline.read(stream.receive)
        snapshot = parse_request_snapshot(raw)
        deadline.remaining()
        yield snapshot
