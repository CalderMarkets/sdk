"""Indexed observations from explicitly selected existing common streams."""
import asyncio
from collections.abc import AsyncGenerator, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from ._cohort import _Cohort, _PullContext, _cleanup, _finite
from .consumers import _close_observation, _correlate_snapshot, _open_stream
from .errors import CalderClientError
from .parsing import parse_stream_receipt
from .types.common import StreamTask
from .polling import _Deadline, _positive
from .serialization import segment
from .streaming import RequestStream
from .traversal import _positive_count
from .types.responses import StreamTaskResponse

if TYPE_CHECKING:
    from .client import CalderClient


@dataclass(frozen=True, slots=True)
class StreamSample:
    index: int
    value: StreamTaskResponse | CalderClientError = field(repr=False)


def group_request_snapshots(client: "CalderClient", identities: Sequence[tuple[str, StreamTask, str]], *,
                            timeout: float, max_snapshots: int,
                            failure_policy: Literal["isolate", "fail_fast"]) -> _PullContext[StreamSample]:
    """Open/receive independently; caller explicitly chooses sibling policy.

    This names only the existing common request route. It does not reconcile
    timed reads, reconnect, cache latest values or join snapshots. Each input
    has at most one executing/ready receive and owns its acquired stream.
    """
    selected = _finite(identities)
    for identity in selected:
        if not isinstance(identity, (tuple, list)) or len(identity) != 3:
            raise ValueError("Explicit account/task/key triples required")
        segment(identity[0], 256)
        if identity[1] not in ("ordinary_order", "market_making"):
            raise ValueError("Explicit supported stream task required")
        segment(identity[2])
    pairs = tuple((identity[0], identity[1], identity[2]) for identity in selected)
    _positive_count(max_snapshots)
    _positive(timeout, "observation timeout")
    if failure_policy not in ("isolate", "fail_fast"):
        raise ValueError("Explicit stream failure policy required")

    async def iterate(deadline: _Deadline) -> AsyncGenerator[StreamSample, None]:
        streams: list[RequestStream | None] = [None] * len(pairs)
        async def work(index: int) -> StreamTaskResponse | CalderClientError:
            account, task, key = pairs[index]
            try:
                stream = streams[index]
                if stream is None:
                    stream = await _open_stream(client, account, task, key, deadline)
                    streams[index] = stream
                if owner.closed:
                    # An opener may return after cooperative cancellation.
                    # Retain it for cleanup, but never start a late receive.
                    await _close_observation(None, stream, failure=True)
                    raise asyncio.CancelledError()
                raw = await deadline.read(stream.receive)
                snapshot = parse_stream_receipt(raw)["request"]
                _correlate_snapshot(snapshot, account, task, key)
                deadline.remaining()
                return snapshot
            except CalderClientError as error:
                stream = streams[index]
                if stream is not None:
                    # Retain the reference for a final idempotent close/retry.
                    await _close_observation(None, stream, failure=True)
                return error
        owner = _Cohort(len(pairs), max(1, len(pairs)), deadline, work)
        primary: BaseException | None = None
        try:
            for _ in range(max_snapshots):
                if owner.exhausted:
                    return
                index, value = await owner.next()
                if isinstance(value, CalderClientError):
                    if failure_policy == "fail_fast":
                        raise value
                else:
                    owner.repeat(index)
                yield StreamSample(index, value)
        except BaseException as error:
            primary = None if isinstance(error, GeneratorExit) else error
            raise
        finally:
            async def close_tasks() -> None:
                await owner.close(primary)
            async def close_streams() -> None:
                # Discover resources AFTER acquisition tasks drain: a pending
                # opener may return during cancellation. No late value emits.
                actions = []
                for stream in streams:
                    if stream is not None:
                        async def close_one(owned: RequestStream = stream) -> None:
                            await _close_observation(None, owned, failure=False)
                        actions.append(close_one)
                await _cleanup(tuple(actions), primary)
            await _cleanup((close_tasks, close_streams), primary)

    def create() -> AsyncGenerator[StreamSample, None]:
        return iterate(_Deadline(timeout))
    return _PullContext(create)
