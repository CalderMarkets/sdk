"""Synthetic submit/read/stop journey through an isolated real-client fixture."""
from examples.typed_configuration import stream_receipt
from examples.typed_configuration import receipt_for, error_receipt
import asyncio
import json
from typing import Any, cast

from calder_markets import CalderTransportError, prepare_operation
from calder_markets.testing import CommonStreamScript, HttpStep, StreamFrame, scripted_client
from calder_markets.types.common import JSONValue
from examples.typed_configuration import timed_configuration


def operations():
    account = {"account_id": "example-account"}
    original = {**account, "task": "timed", "request_key": "example-caller-reference"}
    submit = prepare_operation(
        "start_timed", path_parameters=account,
        body={"request_key": "example-caller-reference", "configuration": cast(JSONValue, timed_configuration())},
    )
    read = prepare_operation(
        "read_request", path_parameters={**original, "task": "timed"},
    )
    stop = prepare_operation(
        "stop_request", path_parameters={**original, "task": "timed"},
    )
    return submit, read, stop


async def demonstrate() -> dict[str, Any]:
    submit, read, stop = operations()
    fixture = scripted_client((
        HttpStep(submit, receipt_for(submit)),
        HttpStep(read, receipt_for(read)),
        HttpStep(stop, receipt_for(stop)),
    ), (CommonStreamScript("example-account", "ordinary_order", "example-stream-original", (
        StreamFrame("text", json.dumps(stream_receipt("example-account", "ordinary_order", "example-stream-original"))),
    )),))
    async with fixture as client:
        reviewed = submit.render()
        if reviewed["body"]["configuration"]["quantity"] != "0.1000":
            raise AssertionError("Reviewed decimal bytes changed")
        created = await client.execute(submit)
        retained = await client.read_timed("example-account", "example-caller-reference")
        # This is the generic common stream, independent of timed reconciliation.
        async with await client.stream("example-account", "ordinary_order", "example-stream-original") as stream:
            observed = await stream.receive()
        stopped = await client.stop_timed("example-account", "example-caller-reference")
    if not fixture.closed:
        raise AssertionError("Offline resources were not closed")
    return {"created": created, "retained": retained, "observed": observed, "stopped": stopped,
            "methods": [method for method, _ in fixture.calls]}


async def demonstrate_uncertain() -> dict[str, Any]:
    """Unknown write → surfaced failure → caller's explicit original GET."""
    submit, read, _ = operations()
    fixture = scripted_client((
        HttpStep(submit, fault="disconnect"),
        HttpStep(read, receipt_for(read)),
    ))
    async with fixture as client:
        try:
            await client.submit_timed("example-account", "example-caller-reference", timed_configuration())
        except CalderTransportError:
            retained = await client.read_timed("example-account", "example-caller-reference")
        else:
            raise AssertionError("Synthetic unknown outcome was not raised")
    if not fixture.closed:
        raise AssertionError("Offline resources were not closed")
    return {"outcome": "unknown", "retained": retained,
            "methods": [method for method, _ in fixture.calls],
            "paths": ["https://offline.invalid" + path for _, path in fixture.calls]}


def main() -> None:
    print(json.dumps({"success": asyncio.run(demonstrate()),
                      "uncertain": asyncio.run(demonstrate_uncertain())}, indent=2))


if __name__ == "__main__":
    main()
