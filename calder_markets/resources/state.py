"""Account-scoped connection information."""
from typing import Any
from . import Resource


class StateResource(Resource):
    async def connection_check(self, account_id: str) -> Any:
        return await self._ready().request("GET", self.account_path(account_id, "connection-check"))
