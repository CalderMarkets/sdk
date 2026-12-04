"""Explicit request-stream ownership. No subscriptions, replay or reconnect."""
import asyncio
import json
from typing import Any

import aiohttp

from .errors import CalderStreamError
from .parsing import parse_stream_receipt


class RequestStream:
    """Read JSON text frames and explicitly close the connection.

    ``receive()`` returns the validated v4 snapshot envelope. Invalid, closed, binary or
    failed frames terminate observation, not the hosted execution. Context use
    is additive; the original ``receive``/``close`` interface remains available.
    """

    def __init__(self, connection: aiohttp.ClientWebSocketResponse, *, account_id: str | None = None, task: str | None = None, request_key: str | None = None):
        self._identity = {"account_id": account_id, "task": task, "request_key": request_key}
        self._connection = connection
        self._closed = False
        self._cleanup_complete = False
        self._receive_cleanup_attempted = False
        self._close_lock = asyncio.Lock()

    @property
    def closed(self) -> bool:
        return self._closed or self._connection.closed

    async def __aenter__(self) -> "RequestStream":
        if self.closed:
            raise CalderStreamError() from None
        return self

    async def __aexit__(self, *_: Any) -> None:
        try:
            await self.close()
        except Exception:
            if not _ or _[0] is None:
                raise

    async def receive(self) -> Any:
        if self.closed:
            raise CalderStreamError() from None
        try:
            message = await self._connection.receive()
            if self.closed or message.type != aiohttp.WSMsgType.TEXT:
                raise CalderStreamError() from None
            return parse_stream_receipt(json.loads(message.data), **self._identity)
        except asyncio.CancelledError:
            self._receive_cleanup_attempted = True
            try:
                await self.close()
            except BaseException as error:
                if isinstance(error, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
                    raise
            raise
        except Exception:
            self._receive_cleanup_attempted = True
            try:
                await self.close()
            except BaseException as error:
                if isinstance(error, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
                    raise
        raise CalderStreamError() from None

    async def close(self) -> None:
        self._closed = True
        failed = False
        async with self._close_lock:
            if self._cleanup_complete:
                return
            try:
                await self._connection.close()
            except Exception:
                failed = True
            else:
                self._cleanup_complete = True
        if failed:
            raise CalderStreamError() from None
