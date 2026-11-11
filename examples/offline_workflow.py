"""Synthetic submit/read/stop journey through an isolated real-client fixture."""
import asyncio
import json
from typing import Any, cast

from calder_markets import CalderTransportError, prepare_operation
from calder_markets.testing import CommonStreamScript, HttpStep, StreamFrame, scripted_client
from calder_markets.types.common import JSONValue
from examples.typed_configuration import timed_configuration


def operations():
    account = {"account_id": "example-account"}
    original = {**account, "request_key": "example-caller-reference"}
    submit = prepare_operation(
        "submit_timed_v1_accounts__account_id__timed_execution_post", path_parameters=account,
        body={"request_key": "example-caller-reference", "config": cast(JSONValue, timed_configuration())},
    )
    read = prepare_operation(
        "read_timed_v1_accounts__account_id__timed_execution__request_key__get", path_parameters=original,
    )
    stop = prepare_operation(
        "stop_timed_v1_accounts__account_id__timed_execution__request_key__stop_post", path_parameters=original,
    )
    return submit, read, stop


async def demonstrate() -> dict[str, Any]:
    submit, read, stop = operations()
    fixture = scripted_client((
        HttpStep(submit, {"example_only": "submission acknowledged"}),
        HttpStep(read, {"example_only": "retained configuration", "config": cast(JSONValue, timed_configuration())}),
        HttpStep(stop, {"example_only": "stop acknowledged"}),
    ), (CommonStreamScript("example-account", "example-caller-reference", (
        StreamFrame("text", '{"observation":"synthetic"}'),
    )),))
    async with fixture as client:
        reviewed = submit.render()
        if reviewed["body"]["config"]["amount"] != "0.1000":
            raise AssertionError("Reviewed decimal bytes changed")
        created = await client.execute(submit)
        retained = await client.read_timed("example-account", "example-caller-reference")
        # This is the generic common stream, independent of timed reconciliation.
        async with await client.stream("example-account", "example-caller-reference") as stream:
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
        HttpStep(read, {"example_only": "caller-selected retained read"}),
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
