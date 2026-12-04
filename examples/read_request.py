"""Read a caller-selected retained request using protected configuration.

Run from the source distribution: python -m examples.read_request
No configuration is loaded until main is explicitly invoked.
"""
import asyncio
from dataclasses import dataclass, field
import json
import os
from collections.abc import Mapping
from typing import Any

from calder_markets import CalderClient
from calder_markets.types import ReadTask
from typing import cast
from calder_markets.serialization import segment


@dataclass(frozen=True)
class ReadSettings:
    endpoint: str
    bearer: str = field(repr=False)
    account_id: str
    task: ReadTask
    request_key: str

    @classmethod
    def from_environment(cls, environment: Mapping[str, str] | None = None) -> "ReadSettings":
        source = os.environ if environment is None else environment
        names = ("CALDER_ENDPOINT", "CALDER_BEARER_TOKEN", "CALDER_ACCOUNT_ID", "CALDER_TASK", "CALDER_REQUEST_KEY")
        missing = [name for name in names if not source.get(name)]
        if missing:
            raise ValueError("Required protected configuration: " + ", ".join(missing))
        if source["CALDER_TASK"] not in ("ordinary_order", "market_making", "timed"):
            raise ValueError("Explicit supported read task required")
        return cls(
            endpoint=source["CALDER_ENDPOINT"], bearer=source["CALDER_BEARER_TOKEN"],
            account_id=segment(source["CALDER_ACCOUNT_ID"], 256),
            task=cast(ReadTask, source["CALDER_TASK"]),
            request_key=segment(source["CALDER_REQUEST_KEY"]),
        )

    def client(self) -> CalderClient:
        return CalderClient(self.endpoint, self.bearer)


async def read_retained(client: CalderClient, settings: ReadSettings) -> Any:
    """Only a GET. The returned JSON belongs to the coordinated serving version."""
    return await client.read(settings.account_id, settings.task, settings.request_key)


def render_result(value: Any) -> str:
    """Keep decimal strings quoted; do not reformat them as financial numbers."""
    return json.dumps(value, indent=2, ensure_ascii=False)


async def run(settings: ReadSettings) -> Any:
    async with settings.client() as client:
        return await read_retained(client, settings)


def main() -> None:
    settings = ReadSettings.from_environment()
    print(render_result(asyncio.run(run(settings))))


if __name__ == "__main__":
    main()
