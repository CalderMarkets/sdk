"""Internal resource groups; every direct call uses recognized preparation."""
from collections.abc import Callable
from typing import Any, Protocol
from ..preparation import PreparedOperation
from ..parsing import parse_operation_response


class Requester(Protocol):
    async def request(self, method: str, path: str, body: Any = None) -> Any: ...


class Resource:
    def __init__(self, ready: Callable[[], Requester]):
        self._ready = ready

    async def _perform(self, prepared: PreparedOperation, *, account_id: str,
                       task: str | None = None, request_key: str | None = None,
                       receipt_id: str | None = None) -> Any:
        parts = prepared.render()
        raw = await self._ready().request(parts["method"], parts["path"], parts.get("body"))
        return parse_operation_response(raw, prepared.operation_id, account_id=account_id,
                                        task=task, request_key=request_key, receipt_id=receipt_id)
