"""Strict per-client synthetic HTTP/common-stream transcripts; no live fallback."""
import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
import json
import threading
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal, NoReturn, cast

import aiohttp

from ._cohort import _cleanup, _finite
from .client import CalderClient
from .preparation import OMITTED, Omitted, PreparedOperation, _execution_parts
from .serialization import segment, to_wire
from .types.common import JSONValue, StreamTask


class ScriptMismatch(AssertionError):
    def __init__(self) -> None:
        super().__init__("Synthetic transcript did not complete exactly")


def _event(value: asyncio.Event | None) -> None:
    if value is not None and type(value) is not asyncio.Event:
        raise TypeError("Asyncio event required")


def _encoded(value: Any) -> bytes:
    return json.dumps(to_wire(value), allow_nan=False, sort_keys=True,
                      separators=(",", ":"), ensure_ascii=True).encode("utf-8")


@dataclass(frozen=True, slots=True)
class BodyChunk:
    data: bytes | Omitted = field(default=OMITTED, repr=False)
    fault: Literal["disconnect", "timeout"] | None = field(default=None, kw_only=True)
    started: asyncio.Event | None = field(default=None, kw_only=True, repr=False)
    release: asyncio.Event | None = field(default=None, kw_only=True, repr=False)

    def __post_init__(self) -> None:
        if self.fault is not None and (type(self.fault) is not str or self.fault not in ("disconnect", "timeout")):
            raise ValueError("Closed synthetic fault required")
        if (self.data is OMITTED) == (self.fault is None):
            raise ValueError("Exactly one byte chunk or fault required")
        if self.data is not OMITTED and (type(self.data) is not bytes or not self.data):
            raise TypeError("Nonempty exact bytes required")
        _event(self.started)
        _event(self.release)


@dataclass(frozen=True, slots=True)
class RawBody:
    chunks: Sequence[BodyChunk] = field(repr=False)

    def __post_init__(self) -> None:
        chunks = _finite(self.chunks)
        if len(chunks) > 256:
            raise ValueError("Bounded raw body required")
        size = 0
        for index, chunk in enumerate(chunks):
            if type(chunk) is not BodyChunk:
                raise TypeError("BodyChunk required")
            if chunk.fault is not None and index != len(chunks) - 1:
                raise ValueError("Raw fault must be final")
            if type(chunk.data) is bytes:
                size += len(chunk.data)
        if size > 2**20:
            raise ValueError("Bounded raw bytes required")
        object.__setattr__(self, "chunks", chunks)


@dataclass(frozen=True, slots=True)
class HttpStep:
    expected: PreparedOperation = field(repr=False)
    reply: JSONValue | Omitted = field(default=OMITTED, repr=False)
    raw: RawBody | Omitted = field(default=OMITTED, kw_only=True, repr=False)
    status_code: int = field(default=200, kw_only=True)
    fault: Literal["disconnect", "timeout"] | None = field(default=None, kw_only=True)
    started: asyncio.Event | None = field(default=None, kw_only=True, repr=False)
    release: asyncio.Event | None = field(default=None, kw_only=True, repr=False)

    def __post_init__(self) -> None:
        _execution_parts(self.expected)
        if type(self.status_code) is not int or not 100 <= self.status_code <= 599:
            raise ValueError("Supported integer HTTP status required")
        if self.fault is not None and (type(self.fault) is not str or self.fault not in ("disconnect", "timeout")):
            raise ValueError("Closed synthetic fault required")
        if sum((self.reply is not OMITTED, self.raw is not OMITTED, self.fault is not None)) != 1:
            raise ValueError("Exactly one reply, raw body or fault required")
        if self.raw is not OMITTED and type(self.raw) is not RawBody:
            raise TypeError("RawBody required")
        if self.reply is not OMITTED:
            object.__setattr__(self, "reply", json.loads(_encoded(self.reply)))
        _event(self.started)
        _event(self.release)


@dataclass(frozen=True, slots=True)
class HttpConversation:
    steps: Sequence[HttpStep] = field(repr=False)

    def __post_init__(self) -> None:
        steps = _finite(self.steps)
        if not steps or any(type(step) is not HttpStep for step in steps):
            raise ValueError("Nonempty HttpStep conversation required")
        keys = []
        for step in steps:
            parts = _execution_parts(step.expected)
            keys.append((parts["method"], parts["path"], _encoded(parts.get("body"))))
        if any(key != keys[0] for key in keys):
            raise ValueError("One exact operation per conversation required")
        object.__setattr__(self, "steps", steps)


@dataclass(frozen=True, slots=True)
class StreamFrame:
    kind: Literal["text", "closed", "error"]
    text: str | None = field(default=None, repr=False)
    started: asyncio.Event | None = field(default=None, kw_only=True, repr=False)
    release: asyncio.Event | None = field(default=None, kw_only=True, repr=False)

    def __post_init__(self) -> None:
        if self.kind not in ("text", "closed", "error"):
            raise ValueError("Closed frame kind required")
        if self.kind == "text":
            if not isinstance(self.text, str):
                raise ValueError("Text frame requires text")
        elif self.text is not None:
            raise ValueError("Non-text frame cannot carry text")
        _event(self.started)
        _event(self.release)


@dataclass(frozen=True, slots=True)
class CommonStreamScript:
    account_id: str = field(repr=False)
    task: StreamTask = field(repr=False)
    request_key: str = field(repr=False)
    frames: Sequence[StreamFrame] = field(repr=False)

    def __post_init__(self) -> None:
        segment(self.account_id, 256)
        if self.task not in ("ordinary_order", "market_making"):
            raise ValueError("Explicit supported stream task required")
        segment(self.request_key)
        frames = _finite(self.frames)
        if any(type(frame) is not StreamFrame for frame in frames):
            raise TypeError("StreamFrame required")
        object.__setattr__(self, "frames", frames)


@dataclass(frozen=True, slots=True)
class _HttpRecord:
    method: str
    path: str
    body: bytes
    reply: bytes
    raw: RawBody | Omitted
    status: int
    fault: str | None
    started: asyncio.Event | None
    release: asyncio.Event | None


async def _gate(started: asyncio.Event | None, release: asyncio.Event | None,
                closed: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for event in (started, release):
        if event is not None and getattr(event, "_loop", None) not in (None, loop):
            raise RuntimeError("Synthetic event belongs to another loop")
    if started is not None:
        started.set()
    if closed.is_set():
        raise ConnectionResetError("Synthetic resource closed")
    if release is None or release.is_set():
        return
    released = asyncio.create_task(release.wait())
    stopped = asyncio.create_task(closed.wait())
    try:
        await asyncio.wait((released, stopped), return_when=asyncio.FIRST_COMPLETED)
        if closed.is_set():
            raise ConnectionResetError("Synthetic resource closed")
    finally:
        released.cancel()
        stopped.cancel()
        # These two private event waiters are always drained, including if a
        # second cancellation arrives during waiter removal.
        async def drain() -> None:
            await asyncio.gather(released, stopped, return_exceptions=True)
        await _cleanup((drain,), None)


class _Response:
    def __init__(self, record: _HttpRecord, timeout: float):
        self.status = record.status
        self.content = self
        self._record = record
        self._timeout = timeout
        self._body: bytes | None = None
        self._offset = 0
        self._chunk = 0
        self._claimed = False
        self._failure: BaseException | None = None
        self._deadline: float | None = None
        self._delivered = bytearray()
        self._closed = asyncio.Event()

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    async def __aenter__(self) -> "_Response":
        try:
            self._deadline = asyncio.get_running_loop().time() + self._timeout
            async with asyncio.timeout_at(self._deadline):
                await _gate(self._record.started, self._record.release, self._closed)
                if self._record.fault == "disconnect":
                    raise ConnectionResetError("Synthetic disconnect")
                if self._record.fault == "timeout":
                    raise TimeoutError("Synthetic timeout")
            return self
        except BaseException:
            await self.close()
            raise

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    async def read(self, count: int) -> bytes:
        if type(count) is not int or count < 0:
            raise ValueError("Nonnegative read count required")
        if count == 0:
            return b""
        if self.closed:
            raise ConnectionResetError("Synthetic response closed")
        if self._failure is not None:
            raise self._failure
        raw = self._record.raw
        if raw is OMITTED:
            part = self._record.reply[self._offset:self._offset + count]
            self._offset += len(part)
            return part
        assert isinstance(raw, RawBody)
        if self._deadline is not None and asyncio.get_running_loop().time() >= self._deadline:
            self._failure = TimeoutError("Synthetic body timeout")
            raise self._failure
        if self._chunk == len(raw.chunks):
            return b""
        chunk = raw.chunks[self._chunk]
        try:
            async with asyncio.timeout_at(self._deadline):
                if not self._claimed:
                    self._claimed = True
                    await _gate(chunk.started, chunk.release, self._closed)
                if chunk.fault == "disconnect":
                    raise ConnectionResetError("Synthetic body disconnect")
                if chunk.fault == "timeout":
                    raise TimeoutError("Synthetic body timeout")
                assert type(chunk.data) is bytes
                part = chunk.data[self._offset:self._offset + count]
                self._offset += len(part)
                self._delivered.extend(part)
                if self._offset == len(chunk.data):
                    self._chunk += 1
                    self._offset = 0
                    self._claimed = False
                return part
        except BaseException as error:
            self._failure = error
            raise

    async def json(self) -> JSONValue:
        if self.closed:
            raise ConnectionResetError("Synthetic response closed")
        if self._record.raw is OMITTED:
            body = self._record.reply if self._body is None else self._body
        else:
            if self._body is None:
                while await self.read(65536):
                    pass
                self._body = bytes(self._delivered)
            body = self._body
            if not body.strip():
                return None
        return cast(JSONValue, json.loads(body.decode("utf-8")))

    async def close(self) -> None:
        self._closed.set()


class _Connection:
    def __init__(self, fixture: "_ScriptedFixture", frames: tuple[StreamFrame, ...]):
        self._fixture = fixture
        self._frames = frames
        self._position = 0
        self._closed = asyncio.Event()

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    async def receive(self) -> Any:
        if self.closed:
            raise ConnectionResetError("Synthetic connection closed")
        if self._position == len(self._frames):
            self._fixture._mismatch()
        frame = self._frames[self._position]
        self._position += 1
        await _gate(frame.started, frame.release, self._closed)
        kind = {"text": aiohttp.WSMsgType.TEXT, "closed": aiohttp.WSMsgType.CLOSED,
                "error": aiohttp.WSMsgType.ERROR}[frame.kind]
        return SimpleNamespace(type=kind, data=frame.text)

    async def close(self) -> None:
        # Remaining frames of an opened stream are intentionally abandoned.
        self._closed.set()


class _ScriptedSession:
    def __init__(self, fixture: "_ScriptedFixture"):
        self._fixture = fixture
        self.closed = False
        self._responses: list[_Response] = []
        self._connections: list[_Connection] = []

    def request(self, method: str, url: str, *, json: Any, allow_redirects: bool,
                **options: Any) -> _Response:
        owner = self._fixture
        if self.closed or allow_redirects is not False or not url.startswith("https://offline.invalid/"):
            owner._mismatch()
        path = url[len("https://offline.invalid"):]
        try:
            body = _encoded(json)
        except Exception:
            owner._mismatch()
        if set(options) - {"timeout"}:
            owner._mismatch()
        timeout = options.get("timeout")
        if timeout is not None and (not isinstance(timeout, aiohttp.ClientTimeout) or timeout.total is None):
            owner._mismatch()
        # Claim synchronously before any controlled await. Only matched HTTP
        # attempts enter the finite body/header-free call ledger.
        record = owner._claim((method, path, body))
        owner._calls.append((method, path))
        response = _Response(record, 150.0 if timeout is None else cast(float, timeout.total))
        self._responses.append(response)
        return response

    async def ws_connect(self, url: str, *, max_msg_size: int) -> _Connection:
        owner = self._fixture
        if self.closed or max_msg_size != 2**20:
            owner._mismatch()
        # Independent cursor, exact common path, including duplicate scripts.
        for index, (path, frames) in enumerate(owner._streams):
            if index not in owner._opened and url == "wss://offline.invalid" + path:
                owner._opened.add(index)
                connection = _Connection(owner, frames)
                self._connections.append(connection)
                return connection
        owner._mismatch()

    async def close(self) -> None:
        if self.closed and self.resources_closed:
            return
        self.closed = True
        resources: tuple[_Response | _Connection, ...] = (*self._responses, *self._connections)
        await _cleanup(tuple(item.close for item in resources), None)

    @property
    def resources_closed(self) -> bool:
        resources: tuple[_Response | _Connection, ...] = (*self._responses, *self._connections)
        return self.closed and all(item.closed for item in resources)


class _ScriptedClient(CalderClient):
    def __init__(self, session: _ScriptedSession):
        super().__init__("https://offline.invalid", "synthetic-offline-bearer")
        self._scripted_session = session

    def _open_session(self) -> aiohttp.ClientSession:
        # Only private factory seam; the production session path is untouched.
        return cast(aiohttp.ClientSession, self._scripted_session)


class _ScriptedFixture:
    def __init__(self, http_steps: Sequence[HttpStep], common_streams: Sequence[CommonStreamScript],
                 http_conversations: Sequence[HttpConversation] = ()):
        conversations = _finite(http_conversations)
        steps = _finite(http_steps)
        if steps and conversations:
            raise ValueError("Strict steps and conversations are exclusive")
        if any(type(item) is not HttpConversation for item in conversations):
            raise TypeError("HttpConversation required")
        self._conversations: dict[tuple[str, str, bytes], tuple[_HttpRecord, ...]] = {}
        self._positions: dict[tuple[str, str, bytes], int] = {}
        if conversations:
            steps = tuple(step for conversation in conversations for step in conversation.steps)
        streams = _finite(common_streams)
        records = []
        for step in steps:
            if type(step) is not HttpStep:
                raise TypeError("HttpStep required")
            parts = _execution_parts(step.expected)
            records.append(_HttpRecord(parts["method"], parts["path"], _encoded(parts.get("body")),
                                       b"" if step.reply is OMITTED else _encoded(step.reply),
                                       step.raw, step.status_code, step.fault, step.started, step.release))
        self._steps = tuple(records)
        offset = 0
        for conversation in conversations:
            group = self._steps[offset:offset + len(conversation.steps)]
            key = (group[0].method, group[0].path, group[0].body)
            if key in self._conversations:
                raise ValueError("Distinct conversation keys required")
            self._conversations[key] = group
            self._positions[key] = 0
            offset += len(group)
        routes = []
        for stream in streams:
            if type(stream) is not CommonStreamScript:
                raise TypeError("CommonStreamScript required")
            path = f"/v4/accounts/{segment(stream.account_id, 256)}/requests/{stream.task}/{segment(stream.request_key)}/stream"
            routes.append((path, tuple(stream.frames)))
        self._streams = tuple(routes)
        self._position = 0
        self._opened: set[int] = set()
        self._calls: list[tuple[str, str]] = []
        self._failed = False
        self._entered = False
        self._exited = False
        self._session = _ScriptedSession(self)
        self._client = _ScriptedClient(self._session)

    def _claim(self, key: tuple[str, str, bytes]) -> _HttpRecord:
        if self._conversations:
            records = self._conversations.get(key)
            if records is None or self._positions[key] >= len(records):
                self._mismatch()
            position = self._positions[key]
            self._positions[key] += 1
            return records[position]
        if self._position >= len(self._steps):
            self._mismatch()
        record = self._steps[self._position]
        if key != (record.method, record.path, record.body):
            self._mismatch()
        self._position += 1
        return record

    def _mismatch(self) -> NoReturn:
        self._failed = True
        raise ScriptMismatch() from None

    @property
    def calls(self) -> tuple[tuple[str, str], ...]:
        return tuple(self._calls)

    @property
    def closed(self) -> bool:
        return self._session.resources_closed

    def assert_complete(self) -> None:
        unused = (any(self._positions[key] != len(records) for key, records in self._conversations.items())
                  if self._conversations else self._position != len(self._steps))
        if self._failed or unused or len(self._opened) != len(self._streams):
            raise ScriptMismatch() from None

    async def __aenter__(self) -> CalderClient:
        if self._entered or self._exited:
            raise RuntimeError("Synthetic context cannot be reused")
        self._entered = True
        try:
            return await self._client.__aenter__()
        except BaseException as primary:
            try:
                await _cleanup((self._session.close,), primary)
            finally:
                self._exited = True
            raise

    async def __aexit__(self, _kind: object, primary: BaseException | None, _tb: object) -> None:
        self._exited = True
        failure: BaseException | None = None
        try:
            await _cleanup((self._client.close, self._session.close), primary)
        except BaseException as error:
            failure = error
        mismatch = False
        try:
            self.assert_complete()
            if not self.closed:
                raise ScriptMismatch()
        except ScriptMismatch:
            mismatch = True
        if (isinstance(failure, (asyncio.CancelledError, KeyboardInterrupt, SystemExit))
                and not isinstance(primary, (asyncio.CancelledError, KeyboardInterrupt, SystemExit))):
            if mismatch:
                failure.add_note("Synthetic transcript incomplete during cleanup")
            raise failure
        if primary is not None:
            if mismatch:
                primary.add_note("Synthetic transcript incomplete during cleanup")
            return
        if mismatch:
            raise ScriptMismatch() from None
        if failure is not None:
            raise failure


def scripted_client(http_steps: Sequence[HttpStep] = (),
                    common_streams: Sequence[CommonStreamScript] = (), *,
                    http_conversations: Sequence[HttpConversation] = ()) -> _ScriptedFixture:
    """Create one isolated, single-use real-client fixture at a fixed origin.

    Keep the returned owner for calls/closed/assert_complete; the context yields
    a CalderClient. Ordinary transport normalization cannot erase a mismatch.
    """
    return _ScriptedFixture(http_steps, common_streams, http_conversations)



if TYPE_CHECKING:
    from .sync import CalderSyncClient


def _sync_thread_guard(thread: int) -> None:
    if threading.get_ident() != thread:
        raise RuntimeError("Synthetic owner belongs to its creating thread")
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise RuntimeError("Use asynchronous fixture from a running event loop")


class _ScriptedSyncFixture:
    def __init__(self, http_steps, common_streams, http_conversations):
        self._thread = threading.get_ident()
        _sync_thread_guard(self._thread)
        # This constructor completes ALL finite freezing before any Runner or
        # sync client allocation. The native inert fixture owns the matcher.
        self._fixture = _ScriptedFixture(http_steps, common_streams, http_conversations)
        self._sync: CalderSyncClient | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._state = "new"
        self._mismatched = False
        self._ordinary: BaseException | None = None
        self._interruption: BaseException | None = None

    @property
    def calls(self) -> tuple[tuple[str, str], ...]:
        _sync_thread_guard(self._thread)
        return self._fixture.calls

    @property
    def closed(self) -> bool:
        _sync_thread_guard(self._thread)
        return (self._state == "closed" and self._fixture.closed
                and (self._loop is None or self._loop.is_closed())
                and (self._sync is None or not self._sync._adapters))

    def assert_complete(self) -> None:
        _sync_thread_guard(self._thread)
        self._fixture.assert_complete()

    def __enter__(self) -> "CalderSyncClient":
        _sync_thread_guard(self._thread)
        if self._state != "new":
            raise RuntimeError("Synthetic context cannot be reused")
        self._state = "entering"
        from .sync import CalderSyncClient
        try:
            client = CalderSyncClient._from_scripted_fixture(self)
        except BaseException as primary:
            self._finish(primary)
            raise
        self._state = "open"
        return client

    def __exit__(self, _kind: object, primary: BaseException | None, _tb: object) -> None:
        self._finish(primary)

    def _remember(self, error: BaseException) -> None:
        if isinstance(error, ScriptMismatch):
            self._mismatched = True
        elif isinstance(error, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
            if self._interruption is None:
                self._interruption = error
        elif self._ordinary is None:
            self._ordinary = error

    def _decide(self, primary: BaseException | None, *, fresh: bool) -> None:
        selected = primary
        if not isinstance(primary, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
            if self._interruption is not None and (fresh or primary is None):
                selected = self._interruption
        if selected is not None:
            note = "Synthetic transcript incomplete during cleanup"
            if self._mismatched and note not in getattr(selected, "__notes__", ()):
                selected.add_note(note)
            if selected is not primary:
                raise selected
            return
        if self._mismatched:
            raise ScriptMismatch() from None
        if self._ordinary is not None:
            raise self._ordinary

    def _finish(self, primary: BaseException | None) -> None:
        _sync_thread_guard(self._thread)
        if self._state == "finishing":
            raise RuntimeError("Synthetic finalization is not reentrant")
        if self._state == "closed":
            # Manual close already consumed the resource pipeline. Only facts
            # remain; a new body primary takes priority over stored failures.
            self._decide(primary, fresh=False)
            return
        self._state = "finishing"
        client = self._sync
        runner = getattr(client, "_runner", None)
        if self._loop is None and runner is not None:
            # A failing get_loop can leave an obtained lazy loop. This is a
            # witness only: never initialize another loop during rollback.
            self._loop = getattr(runner, "_loop", None)
        live = runner is not None and self._loop is not None and not self._loop.is_closed()
        try:
            if live and client is not None:
                for error in client._close_adapters():
                    self._remember(error)
                if self._fixture._entered and not self._fixture._exited:
                    try:
                        client._run(lambda: self._fixture.__aexit__(
                            type(primary) if primary is not None else None, primary,
                            primary.__traceback__ if primary is not None else None))
                    except BaseException as error:
                        self._remember(error)
                # Native idempotent session fallback, never another fixture
                # exit/entry, and only after actual entry attempted resources.
                if self._fixture._entered and not self._fixture.closed:
                    try:
                        client._run(self._fixture._session.close)
                    except BaseException as error:
                        self._remember(error)
        finally:
            if client is not None:
                client._closed = True
            if runner is not None:
                try:
                    runner.close()
                except BaseException as error:
                    self._remember(error)
            self._state = "closed"
            try:
                self._fixture.assert_complete()
            except ScriptMismatch:
                self._mismatched = True
            if self._fixture._entered and not self._fixture.closed:
                self._mismatched = True
            if self._loop is not None and not self._loop.is_closed():
                self._mismatched = True
            adapters = getattr(client, "_adapters", ()) if client is not None else ()
            if adapters:
                self._mismatched = True
        self._decide(primary, fresh=True)


def scripted_sync_client(http_steps: Sequence[HttpStep] = (),
                         common_streams: Sequence[CommonStreamScript] = (), *,
                         http_conversations: Sequence[HttpConversation] = ()) -> _ScriptedSyncFixture:
    """Offline owner yielding the real same-thread synchronous public client."""
    return _ScriptedSyncFixture(http_steps, common_streams, http_conversations)
