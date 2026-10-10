"""Timed limit execution and original-handle reads, stops and recovery."""
from typing import Any
from uuid import UUID

from . import Resource
from ..types.execution import LimitTWAPRequest


class OrdersResource(Resource):

    async def read(self, account_id: str, request_key: str) -> Any:
        return await self._read(account_id, "requests", request_key)

    async def stop(self, account_id: str, request_key: str) -> Any:
        return await self._stop(account_id, "requests", request_key)

    async def recovery(self, account_id: str, request_key: str, operation: str, receipt_id: str) -> Any:
        if operation not in ("capture", "attach", "read", "stop") or str(UUID(receipt_id)) != receipt_id:
            raise ValueError("Explicit original recovery operation/reference required")
        path = self.request_path(account_id, "requests", request_key) + "/recovery/" + operation
        return await self._ready().request("POST", path, {"receipt_id": receipt_id})

    async def submit_timed(self, account_id: str, request_key: str, config: LimitTWAPRequest | dict[str, Any]) -> Any:
        return await self._canonical("submit_timed_v1_accounts__account_id__timed_execution_post", account_id, request_key, config)

    async def read_timed(self, account_id: str, request_key: str) -> Any:
        return await self._read(account_id, "timed-execution", request_key)

    async def stop_timed(self, account_id: str, request_key: str) -> Any:
        return await self._stop(account_id, "timed-execution", request_key)
