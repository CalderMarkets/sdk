"""Single-origin, single-send aiohttp boundary shared by every resource."""
import asyncio
import time
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from .diagnostics import ExecutionResult
from .options import RequestOptions
from .errors import (
    CalderClientError, CalderResponseError, CalderTimeoutError,
    CalderTransportError, status_error,
)


def endpoint_origin(endpoint: str, allow_loopback_http: bool) -> str:
    parsed = urlsplit(endpoint)
    if (parsed.username or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in ("", "/")):
        raise ValueError("Use a plain endpoint origin without credentials, path or query")
    local = parsed.hostname in ("127.0.0.1", "localhost", "::1")
    if not parsed.hostname or (parsed.scheme != "https" and not (
        allow_loopback_http and local and parsed.scheme == "http"
    )):
        raise ValueError("HTTPS endpoint required")
    return endpoint.rstrip("/")


async def reject_redirect(_session: Any, _context: Any, params: Any) -> None:
    """Reject the redirect before aiohttp can forward an authenticated WS hop."""
    params.response.close()
    raise status_error(params.response.status)


def open_session(bearer_token: str) -> aiohttp.ClientSession:
    trace = aiohttp.TraceConfig()
    trace.on_request_redirect.append(reject_redirect)
    session = aiohttp.ClientSession(
        headers={"Authorization": "Bearer " + bearer_token},
        timeout=aiohttp.ClientTimeout(total=150),
        trust_env=False,
        trace_configs=[trace],
    )
    # aiohttp==3.14.4 internally retries eligible GET/WS handshakes by default.
    # This pinned session-local switch controls its real retry loop, not a
    # global patch or merely the SDK invocation count.
    session._retry_connection = False
    return session


async def _bounded_body(response: aiohttp.ClientResponse, limit: int) -> None:
    """Accumulate at most limit delivered decompressed bytes, plus one probe.

    aiohttp's native json() keeps MIME, charset and decoder semantics. Its
    pinned cached-body slot avoids a second unbounded read. This is a body
    accumulation ceiling, not a decompressor/process-memory or CPU limit.
    """
    body = bytearray()
    while True:
        chunk = await response.content.read(min(65536, limit - len(body) + 1))
        if not chunk:
            break
        if len(chunk) > limit - len(body):
            raise ValueError("Response byte limit exceeded")
        body.extend(chunk)
    response._body = bytes(body)


class ScopedTransport:
    """Internal router; resource paths originate only in the SDK's fixed routes."""

    def __init__(self, session: aiohttp.ClientSession, base_url: str):
        self._session = session
        self._origin = base_url

    async def request(self, method: str, path: str, body: Any = None) -> Any:
        return (await self._send(method, path, body, None))[0]

    async def request_with_info(
        self, method: str, path: str, body: Any, options: RequestOptions,
    ) -> ExecutionResult:
        return (await self._send(method, path, body, options))[0]

    async def _send(
        self, method: str, path: str, body: Any, options: RequestOptions | None,
    ) -> tuple[Any, int, float]:
        failure: CalderClientError
        started = time.monotonic()
        status = None
        # Existing methods keep the exact dependency call/default session timeout.
        # Prepared execution rejects late success after cooperative processing.
        # Synchronous decode/copy cannot be preempted by the I/O timer.
        settings: dict[str, Any] = {} if options is None else {"timeout": aiohttp.ClientTimeout(total=options.timeout)}
        try:
            async with self._session.request(
                method, self._origin + path, json=body, allow_redirects=False, **settings
            ) as response:
                status = response.status
                if not 200 <= status < 300:
                    failure = status_error(status)
                    # A valid bounded error contributes only closed enum metadata.
                    try:
                        from .validation import _validate
                        await _bounded_body(response, min(65536, options.max_response_bytes)
                                            if options is not None and options.max_response_bytes is not None else 65536)
                        error_data = await response.json()
                        if not _validate({"$ref": "#/components/schemas/ErrorResponse"}, error_data):
                            failure.code = error_data["error"]["code"]
                            failure.next_action = error_data["error"].get("next_action")
                        del error_data
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        pass
                else:
                    try:
                        await _bounded_body(response, options.max_response_bytes
                                            if options is not None and options.max_response_bytes is not None else 2**20)
                        data = await response.json()
                        # Prepared results detach once inside the safe boundary.
                        # Legacy direct calls retain the original decoded object.
                        result = data if options is None else ExecutionResult(data, status, 0.0)
                        elapsed = time.monotonic() - started
                        if options is not None and elapsed >= options.timeout:
                            raise asyncio.TimeoutError()
                        if options is not None:
                            object.__setattr__(result, "elapsed_seconds", elapsed)
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        raise
                    except Exception:
                        failure = CalderResponseError(status)
                    else:
                        return result, status, elapsed
        except CalderClientError as error:
            failure = error
        except asyncio.TimeoutError:
            failure = CalderTimeoutError(status)
        except Exception:
            failure = CalderTransportError(status)
        failure.elapsed_seconds = time.monotonic() - started
        raise failure from None

    async def connect_stream(self, path: str) -> aiohttp.ClientWebSocketResponse:
        endpoint = self._origin.replace("https://", "wss://", 1).replace("http://", "ws://", 1)
        failure: CalderClientError
        try:
            return await self._session.ws_connect(endpoint + path, max_msg_size=2**20)
        except CalderClientError:
            raise
        except aiohttp.WSServerHandshakeError as error:
            failure = status_error(error.status)
        except asyncio.TimeoutError:
            failure = CalderTimeoutError()
        except Exception:
            failure = CalderTransportError()
        # Raise outside the dependency handler: no raw request/headers context.
        raise failure from None
