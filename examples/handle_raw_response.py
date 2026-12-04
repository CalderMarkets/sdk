"""Quarantine an unavailable original; explicitly continue with another read."""
from examples.typed_configuration import receipt_for, error_receipt
import asyncio
import json
from calder_markets import CalderClientError, RequestOptions
from calder_markets.testing import BodyChunk, RawBody, HttpStep, scripted_client
from examples.collect_originals import original_reads


async def read_available(client, original):
    try:
        result = await client.execute_with_info(original, options=RequestOptions(1, 65536))
    except CalderClientError:
        return {"available": False}
    # No value reaches downstream processing until the complete read succeeds.
    return {"available": True, "status": result.status_code}


async def demonstrate():
    a, b, _ = original_reads()
    fixture = scripted_client((HttpStep(a, raw=RawBody((BodyChunk(b'{"amount":'),))),
                               HttpStep(b, receipt_for(b ,quantity="0.0200"))))
    async with fixture as client:
        quarantined = await read_available(client, a)
        retained = await read_available(client, b)
    return {"first": quarantined, "independent": retained, "closed": fixture.closed}


def main():
    print(json.dumps(asyncio.run(demonstrate())))


if __name__ == "__main__":
    main()
