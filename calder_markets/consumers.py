"""Caller-started serial snapshot consumption with owned stream cleanup."""
import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import TYPE_CHECKING

from .errors import CalderStreamError
from .polling import _Deadline
from .snapshots import iter_request_snapshots
from .traversal import _positive_count
from .streaming import RequestStream
from .types.responses import RequestSnapshot

if TYPE_CHECKING:
    from .client import CalderClient


async def _open_stream(client: "CalderClient", account_id: str, request_key: str, deadline: _Deadline) -> RequestStream:
    stream = None
    async def acquire() -> RequestStream:
        nonlocal stream
        stream = await client.stream(account_id, request_key)
        return stream
    try:
        return await deadline.read(acquire)
    except BaseException:
        if stream is not None:
            await _close_observation(None, stream, failure=True)
        raise


def _correlate_snapshot(snapshot: RequestSnapshot, request_key: str) -> None:
    if snapshot["request_key"] != request_key:
        raise CalderStreamError() from None


async def _close_observation(
    iterator: AsyncGenerator[RequestSnapshot, None] | None,
    stream: RequestStream, failure: bool,
) -> None:
    try:
        try:
            if iterator is not None:
                await iterator.aclose()
        except BaseException:
            # Always attempt stream cleanup after an iterator close failure.
            try:
                await stream.close()
            except BaseException as error:
                if isinstance(error, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
                    raise
                # A non-control close fault leaves the iterator failure primary.
            raise
        else:
            await stream.close()
    except BaseException as error:
        if isinstance(error, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)) or not failure:
            raise


async def consume_request_snapshots(
    client: "CalderClient", account_id: str, request_key: str,
    callback: Callable[[RequestSnapshot], Awaitable[None]], *,
    max_snapshots: int, timeout: float,
) -> int:
    """Receive then await one callback; no queue, replay or hidden producer.

    The deadline covers opening, receiving and callbacks. Cancellation is
    cooperative and cleanup is awaited. The stream, not the client, is owned.
    """
    _positive_count(max_snapshots)
    if not callable(callback):
        raise TypeError("Snapshot callback required")
    deadline = _Deadline(timeout)
    stream = await _open_stream(client, account_id, request_key, deadline)
    iterator = None
    failure = False
    try:
        iterator = iter_request_snapshots(stream, max_snapshots=max_snapshots, timeout=deadline.remaining())
        completed = 0
        async for snapshot in iterator:
            _correlate_snapshot(snapshot, request_key)
            await deadline.read(lambda: callback(snapshot))
            completed += 1
        return completed
    except BaseException:
        failure = True
        raise
    finally:
        await _close_observation(iterator, stream, failure)
