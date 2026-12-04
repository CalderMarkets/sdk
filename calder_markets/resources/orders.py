"""Selected task-qualified read/stop, timed submission and original recovery."""
from typing import Any
from . import Resource
from ..preparation import prepare_operation
from ..serialization import to_wire
from ..types.common import ReadTask, StopTask, RecoveryOperation
from ..types.execution import PolicyTimed
from ..types.responses import RequestSnapshot, RecoveryResponse


class OrdersResource(Resource):
    async def read(self, account_id: str, task: ReadTask, request_key: str) -> RequestSnapshot:
        prepared = prepare_operation("read_request", path_parameters={"account_id": account_id, "task": task, "request_key": request_key})
        return await self._perform(prepared, account_id=account_id, task=task, request_key=request_key)

    async def stop(self, account_id: str, task: StopTask, request_key: str) -> RequestSnapshot:
        prepared = prepare_operation("stop_request", path_parameters={"account_id": account_id, "task": task, "request_key": request_key})
        return await self._perform(prepared, account_id=account_id, task=task, request_key=request_key)

    async def recovery(self, account_id: str, request_key: str, operation: RecoveryOperation, receipt_id: str) -> RecoveryResponse:
        if operation not in ("capture", "attach", "read", "stop"):
            raise ValueError("Explicit recovery operation required")
        prepared = prepare_operation(operation + "_recovery", path_parameters={"account_id": account_id, "request_key": request_key}, body={"receipt_id": receipt_id})
        return await self._perform(prepared, account_id=account_id, request_key=request_key, receipt_id=receipt_id)

    async def submit_timed(self, account_id: str, request_key: str, config: PolicyTimed | dict[str, Any]) -> RequestSnapshot:
        prepared = prepare_operation("start_timed", path_parameters={"account_id": account_id}, body={"request_key": request_key, "configuration": to_wire(config)})
        return await self._perform(prepared, account_id=account_id, task="timed", request_key=request_key)

    async def read_timed(self, account_id: str, request_key: str) -> RequestSnapshot:
        return await self.read(account_id, "timed", request_key)

    async def stop_timed(self, account_id: str, request_key: str) -> RequestSnapshot:
        return await self.stop(account_id, "timed", request_key)
