"""Synthetic aiohttp boundaries. No grants, accounts or outside networking."""
from collections import deque
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass
import socket
from types import SimpleNamespace
from typing import Any

import aiohttp
import pytest

from calder_markets import CalderClient


@dataclass
class Sent:
    method: str
    url: str
    body: Any
    headers: dict[str, str]
    allow_redirects: bool


_DEFAULT_REPLY = object()


class Reply:
    def __init__(self, value=_DEFAULT_REPLY, *, status=200, error=None):
        self.status = status
        self.value = value
        self.error = error
        self.closed = False
        self.json_reads = 0
        self.exits = 0
        self.content = self
        self._encoded = None

    async def read(self, count):
        import json
        if self._encoded is None:
            self._encoded = json.dumps(self.value).encode()
        part, self._encoded = self._encoded[:count], self._encoded[count:]
        return part

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        self.exits += 1
        self.closed = True

    async def json(self):
        self.json_reads += 1
        if self.error is not None:
            raise self.error
        return self.value

    def close(self):
        self.closed = True


class StreamConnection:
    def __init__(self, frames=()):
        self.frames = deque(frames)
        self.closed = False
        self.receive_count = 0
        self.close_count = 0

    async def receive(self):
        self.receive_count += 1
        if self.closed or not self.frames:
            return SimpleNamespace(type=aiohttp.WSMsgType.CLOSED, data=None)
        item = self.frames.popleft()
        if isinstance(item, BaseException):
            raise item
        return item

    async def close(self):
        self.close_count += 1
        self.closed = True


def text_frame(value):
    return SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=value)


class Session:
    def __init__(self, **configuration):
        self.configuration = configuration
        self.headers = configuration["headers"]
        self.replies = deque()
        self.sent = []
        self.sockets = []
        self.connections = deque()
        self.close_count = 0
        self.closed = False

    def request(self, method, url, *, json, allow_redirects, **options):
        self.sent.append(Sent(method, url, deepcopy(json), dict(self.headers), allow_redirects))
        if not self.replies:
            raise AssertionError("Unscripted HTTP request")
        item = self.replies.popleft()
        if isinstance(item, BaseException):
            raise item
        if isinstance(item, Reply) and item.value is _DEFAULT_REPLY:
            from examples.typed_configuration import request_receipt, connection_receipt, recovery_receipt
            from urllib.parse import urlsplit
            parts = urlsplit(url).path.split("/")
            if parts[-1] == "connection":
                item.value = connection_receipt(parts[3])
            elif "recovery" in parts:
                item.value = recovery_receipt(parts[3], parts[5], parts[7], json["receipt_id"])
            elif parts[-1] == "timed-orders":
                item.value = request_receipt(parts[3], "timed", json["request_key"], operation="submit")
            else:
                item.value = request_receipt(parts[3], parts[5], parts[6], operation="stop" if parts[-1] == "stop" else "read")
        return item

    async def ws_connect(self, url, *, max_msg_size):
        self.sockets.append((url, max_msg_size, dict(self.headers)))
        if not self.connections:
            raise AssertionError("Unscripted stream connection")
        connection = self.connections.popleft()
        if isinstance(connection, BaseException):
            raise connection
        return connection

    async def close(self):
        self.close_count += 1
        self.closed = True


@pytest.fixture(autouse=True)
def no_external_network(monkeypatch):
    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    def local_address(address):
        return isinstance(address, tuple) and address[0] in ("127.0.0.1", "::1")
    def connect(sock, address):
        if not local_address(address):
            raise AssertionError("Outside networking disabled")
        return original_connect(sock, address)
    def connect_ex(sock, address):
        if not local_address(address):
            raise AssertionError("Outside networking disabled")
        return original_connect_ex(sock, address)
    monkeypatch.setattr(socket.socket, "connect", connect)
    monkeypatch.setattr(socket.socket, "connect_ex", connect_ex)


@asynccontextmanager
async def loopback_service(handler):
    from aiohttp import web
    application = web.Application()
    application.router.add_route("*", "/{tail:.*}", handler)
    runner = web.AppRunner(application)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    try:
        await site.start()
        assert site._server is not None
        port = site._server.sockets[0].getsockname()[1]
        yield "http://127.0.0.1:" + str(port)
    finally:
        await runner.cleanup()


@pytest.fixture
def sessions(monkeypatch):
    opened = []
    def factory(**kwargs):
        session = Session(**kwargs)
        opened.append(session)
        return session
    monkeypatch.setattr(aiohttp, "ClientSession", factory)
    return opened


@pytest.fixture
def client():
    return CalderClient("https://scoped.invalid", "synthetic-bearer")
