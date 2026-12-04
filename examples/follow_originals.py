"""Follow intermediate common/timed reads with an explicit caller predicate."""
from examples.typed_configuration import receipt_for, error_receipt
import asyncio
import json

from calder_markets import CalderClientError, ExecutionResult
from calder_markets.monitoring import monitor_reads
from calder_markets.testing import HttpStep, scripted_client
from examples.collect_originals import original_reads


def selected_by_application(index: int, result: ExecutionResult) -> bool:
    # These are this example's synthetic fields, not SDK terminal-state rules.
    if not isinstance(result.data, dict):
        return False
    worker = result.data.get("worker")
    return (isinstance(worker, dict) and worker.get("availability") == "reported"
            and worker.get("state") == "completed")


async def demonstrate():
    a, b, _ = original_reads()
    fixture = scripted_client((
        HttpStep(a, receipt_for(a ,quantity="0.0100")),
        HttpStep(b, error_receipt(), status_code=403),
        HttpStep(a, receipt_for(a ,quantity="0.0200", worker="completed")),
    ))
    delivered = []
    async with fixture as client:
        async with monitor_reads(client, (a, b), done=selected_by_application,
                                 interval=0.01, concurrency=1, timeout=2, max_samples=8) as samples:
            async for sample in samples:
                outcome = sample.outcome
                delivered.append({"index": outcome.index, "number": sample.number,
                                  "error": isinstance(outcome.value, CalderClientError),
                                  "data": outcome.value.data if isinstance(outcome.value, ExecutionResult) else None})
        fixture.assert_complete()
    return delivered


async def stop_early():
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, receipt_for(a)),))
    async with fixture as client:
        async with monitor_reads(client, (a, b), done=selected_by_application,
                                 interval=1, concurrency=1, timeout=2, max_samples=8) as samples:
            async for sample in samples:
                first = sample.outcome.index
                break
        # No next demand: B and repeated A were never sent.
        if len(fixture.calls) != 1:
            raise AssertionError("Work continued after early break")
    return {"first": first, "closed": fixture.closed}


def main() -> None:
    print(json.dumps({"samples": asyncio.run(demonstrate()),
                      "early": asyncio.run(stop_early())}, indent=2))


if __name__ == "__main__":
    main()
