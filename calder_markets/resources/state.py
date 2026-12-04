"""Account-scoped connection receipt."""
from . import Resource
from ..preparation import prepare_operation
from ..types.responses import ConnectionResponse


class StateResource(Resource):
    async def connection_check(self, account_id: str) -> ConnectionResponse:
        prepared = prepare_operation("check_connection", path_parameters={"account_id": account_id})
        return await self._perform(prepared, account_id=account_id)
