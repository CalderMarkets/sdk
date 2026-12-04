"""Application cancellation at a witnessed body checkpoint, without a retry."""
from examples.typed_configuration import receipt_for, error_receipt
import asyncio
import json
from calder_markets.testing import BodyChunk, RawBody, HttpStep, scripted_client
from examples.collect_originals import original_reads
from examples.handle_raw_response import read_available


async def demonstrate():
    a, b, _ = original_reads()
    waiting, release = asyncio.Event(), asyncio.Event()
    fixture = scripted_client((HttpStep(a, raw=RawBody((BodyChunk(json.dumps(receipt_for(a)).encode()[:-1]),
                                BodyChunk(b'}', started=waiting, release=release)))),
                               HttpStep(b, receipt_for(b))))
    committed = False
    async with fixture as client:
        task = asyncio.create_task(client.execute(a))
        try:
            await asyncio.wait_for(waiting.wait(), 1)
            task.cancel("application-withdrawal")
            try:
                await task
            except asyncio.CancelledError as error:
                canceled = error.args == ("application-withdrawal",)
            else:
                committed = True
                canceled = False
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        independent = await read_available(client, b)
    return {"canceled": canceled, "committed": committed, "released": release.is_set(),
            "independent": independent, "closed": fixture.closed}


def main():
    print(json.dumps(asyncio.run(demonstrate())))


if __name__ == "__main__":
    main()
