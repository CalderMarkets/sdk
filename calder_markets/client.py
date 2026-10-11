"""Async timed execution and original-handle request observation."""
import asyncio
from typing import Any
import aiohttp

from .preparation import PreparedOperation, _execution_parts
from .options import RequestOptions
from .diagnostics import ExecutionResult
from .types.common import JSONValue

from .types import LimitTWAPRequest

from .errors import CalderClientError, CalderTransportError
from .resources.orders import OrdersResource
from .resources.state import StateResource
from .serialization import segment as _segment
from .streaming import RequestStream
from .transport import ScopedTransport, endpoint_origin, open_session


class CalderClient:
    def __init__(self, endpoint: str, bearer_token: str, *, allow_loopback_http: bool = False):
        self._endpoint = endpoint_origin(endpoint, allow_loopback_http)
        if not isinstance(bearer_token, str) or not bearer_token or "\r" in bearer_token or "\n" in bearer_token:
            raise ValueError("Invalid protected bearer configuration")
        self._token = bearer_token
        self._session: aiohttp.ClientSession | None = None
        self._router: ScopedTransport | None = None
        self._close_lock = asyncio.Lock()
        self._orders = OrdersResource(self._ready)
        self._state = StateResource(self._ready)

    def _open_session(self) -> aiohttp.ClientSession:
        return open_session(self._token)

    async def __aenter__(self) -> "CalderClient":
        if self._session is not None:
            raise RuntimeError("Client already open")
        self._session = self._open_session()
        self._router = ScopedTransport(self._session, self._endpoint)
        return self

    async def __aexit__(self, *_: Any) -> None:
        try:
            await self.close()
        except Exception:
            if not _ or _[0] is None:
                raise

    async def close(self) -> None:
        session = self._session
        self._router = None
        if session is None:
            return
        failed = False
        async with self._close_lock:
            if self._session is not session:
                return
            try:
                await session.close()
            except Exception:
                failed = True
            else:
                self._session = None
        if failed:
            raise CalderTransportError()

    def _ready(self) -> ScopedTransport:
        if self._router is None:
            raise RuntimeError("Use the client async context manager")
        return self._router

    async def execute(self, prepared: PreparedOperation, *, options: RequestOptions | None = None) -> JSONValue:
        return (await self.execute_with_info(prepared, options=options)).data

    async def execute_with_info(
        self, prepared: PreparedOperation, *, options: RequestOptions | None = None,
    ) -> ExecutionResult:
        if options is not None and type(options) is not RequestOptions:
            raise TypeError("RequestOptions required")
        selected = options if options is not None else RequestOptions()
        parts = _execution_parts(prepared)
        path = parts["path"]
        return await self._ready().request_with_info(parts["method"], path, parts.get("body"), selected)

    async def stream(self, account_id: str, request_key: str) -> RequestStream:
        router = self._ready()
        path = f"/v1/accounts/{_segment(account_id, 256)}/requests/{_segment(request_key)}/stream"
        return RequestStream(await router.connect_stream(path))


    async def read(self, account_id: str, request_key: str) -> Any:
        return await self._orders.read(account_id, request_key)

    async def submit_timed(self, account_id: str, request_key: str, config: LimitTWAPRequest | dict[str, Any]) -> Any:
        return await self._orders.submit_timed(account_id, request_key, config)

    async def read_timed(self, account_id: str, request_key: str) -> Any:
        return await self._orders.read_timed(account_id, request_key)

    async def stop_timed(self, account_id: str, request_key: str) -> Any:
        return await self._orders.stop_timed(account_id, request_key)


    async def stop(self, account_id: str, request_key: str) -> Any:
        return await self._orders.stop(account_id, request_key)

    async def recovery(self, account_id: str, request_key: str, operation: str, receipt_id: str) -> Any:
        return await self._orders.recovery(account_id, request_key, operation, receipt_id)


    async def connection_check(self, account_id: str) -> Any:
        return await self._state.connection_check(account_id)
