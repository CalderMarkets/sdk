"""Use exact scalar leaves, retaining null separately from missing."""
from examples.typed_configuration import receipt_for, error_receipt
import asyncio
import json
from calder_markets import select_read_values
from calder_markets.testing import HttpStep, scripted_client
from examples.collect_originals import original_reads


def selected_application(result):
    values = select_read_values(result, ("/intent/terms/quantity", "/references/venue_order_id", "/observations", "/worker/availability"),
                                max_value_bytes=128, max_total_bytes=256)
    return [{"slot": index, "present": item.present,
             **({"value": item.value} if item.present else {})} for index, item in enumerate(values)]


async def demonstrate():
    original, _, _ = original_reads()
    fixture = scripted_client((HttpStep(original, receipt_for(original ,quantity="0.0100")),))
    async with fixture as client:
        return selected_application(await client.execute_with_info(original))


def main():
    print(json.dumps(asyncio.run(demonstrate())))


if __name__ == "__main__":
    main()
