"""Internal endpoint groups sharing the same scoped, ready-state transport."""
from collections.abc import Callable
from typing import Any, Protocol

from ..serialization import segment, to_wire
from ..preparation import OMITTED, prepare_operation


class Requester(Protocol):
    async def request(self, method: str, path: str, body: Any = None) -> Any: ...


class Resource:
    def __init__(self, ready: Callable[[], Requester]):
        self._ready = ready

    @staticmethod
    def account_path(account_id: str, family: str) -> str:
        return f"/v1/accounts/{segment(account_id, 256)}/{family}"

    @classmethod
    def request_path(cls, account_id: str, family: str, request_key: str, limit: int = 512) -> str:
        return cls.account_path(account_id, family) + "/" + segment(request_key, limit)


    async def _read(self, account_id: str, family: str, request_key: str) -> Any:
        return await self._ready().request("GET", self.request_path(account_id, family, request_key))

    async def _stop(self, account_id: str, family: str, request_key: str) -> Any:
        return await self._ready().request(
            "POST", self.request_path(account_id, family, request_key) + "/stop"
        )

    # Canonical direct and prepared calls share the same structural checks.
    async def _canonical(self, operation_id: str, account_id: str, request_key: str, config: Any = OMITTED) -> Any:
        paths = {"account_id": account_id}
        body: Any = OMITTED
        if config is OMITTED:
            paths["request_key"] = request_key
        else:
            body = {"request_key": request_key, "config": to_wire(config)}
        prepared = prepare_operation(operation_id, path_parameters=paths, body=body)
        parts = prepared.render()
        return await self._ready().request(parts["method"], parts["path"], parts.get("body"))
