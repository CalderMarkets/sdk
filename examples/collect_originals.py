"""Explicit finite reads: ordered facts, completion order and partial deadline."""
from examples.typed_configuration import receipt_for, error_receipt
import asyncio
import json

from calder_markets import CalderClientError, ExecutionResult, prepare_operation
from calder_markets.collection import collect_reads
from calder_markets.testing import HttpStep, scripted_client


def original_reads():
    return (
        prepare_operation("read_request",
                          path_parameters={**{"account_id": "example-account", "request_key": "original-a"}, "task": "ordinary_order"}),
        prepare_operation("read_request",
                          path_parameters={**{"account_id": "example-account", "request_key": "original-b"}, "task": "timed"}),
        prepare_operation("check_connection",
                          path_parameters={"account_id": "example-account"}),
    )


async def demonstrate():
    operations = original_reads()
    a_started, b_started, b_returned = asyncio.Event(), asyncio.Event(), asyncio.Event()
    a_release, b_release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((
        HttpStep(operations[0], receipt_for(operations[0]), started=a_started, release=a_release),
        HttpStep(operations[1], receipt_for(operations[1]), started=b_started, release=b_release),
        HttpStep(operations[2], error_receipt(), status_code=403, started=b_returned),
    ))
    async with fixture as client:
        task = asyncio.create_task(collect_reads(client, operations, concurrency=2, timeout=2))
        try:
            await asyncio.wait_for(a_started.wait(), 1)
            await asyncio.wait_for(b_started.wait(), 1)
            b_release.set()
            # C can start only after B frees a slot while A is still held.
            await asyncio.wait_for(b_returned.wait(), 1)
            if a_release.is_set():
                raise AssertionError("A released before independent B completion")
            a_release.set()
            results = await task
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    return [{"index": item.index, "attempted": item.attempted,
             "data": item.value.data if isinstance(item.value, ExecutionResult) else None,
             "error": isinstance(item.value, CalderClientError)} for item in results]


async def partial_deadline():
    operations = original_reads()
    # Only admitted requests are scripted; an erroneous extra send is a mismatch.
    fixture = scripted_client((
        HttpStep(operations[0], receipt_for(operations[0])),
        HttpStep(operations[1], receipt_for(operations[1]), release=asyncio.Event()),
    ))
    async with fixture as client:
        results = await collect_reads(client, operations, concurrency=1, timeout=0.05)
    return [{"index": item.index, "attempted": item.attempted,
             "ok": isinstance(item.value, ExecutionResult)} for item in results]


def main() -> None:
    print(json.dumps({"ordered": asyncio.run(demonstrate()),
                      "partial": asyncio.run(partial_deadline())}, indent=2))


if __name__ == "__main__":
    main()
