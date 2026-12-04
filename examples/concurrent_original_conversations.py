"""Independent application tasks share a real client and exact finite histories."""
from examples.typed_configuration import receipt_for, error_receipt
import asyncio
import json
from calder_markets import CalderClientError, monitor_reads
from calder_markets.testing import HttpConversation, HttpStep, scripted_client
from examples.collect_originals import original_reads
from examples.follow_originals import selected_by_application
from examples.observe_read_values import histories


async def follow_original(client, original):
    facts = []
    async with monitor_reads(client, (original,), done=selected_by_application, interval=0.01,
                              concurrency=1, timeout=2, max_samples=4) as samples:
        async for sample in samples:
            failed = isinstance(sample.outcome.value, CalderClientError)
            facts.append({"number": sample.number, "available": not failed})
    return facts


async def run_application(client, originals, *, reverse=False):
    # Task identity is application-owned. Same-key slot assignment would be
    # invocation order, never inferred logical caller or completion order.
    ordered = tuple(reversed(originals)) if reverse else originals
    tasks = [asyncio.create_task(follow_original(client, original)) for original in ordered]
    try:
        observed = await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    retained = await client.execute_with_info(originals[0])
    return {"observed": observed, "retained_status": retained.status_code}


async def demonstrate(reverse=False):
    a, b, _ = original_reads()
    first, second = histories(a, b)
    fixture = scripted_client(http_conversations=(
        HttpConversation((*first.steps, HttpStep(a, receipt_for(a)))), second))
    async with fixture as client:
        result = await run_application(client, (a, b), reverse=reverse)
    return {**result, "closed": fixture.closed}


def main():
    print(json.dumps(asyncio.run(demonstrate())))


if __name__ == "__main__":
    main()
