"""Use exact scalar leaves, retaining null separately from missing."""
import asyncio
import json
from calder_markets import select_read_values
from calder_markets.testing import HttpStep, scripted_client
from examples.collect_originals import original_reads


def selected_application(result):
    values = select_read_values(result, ("/amount", "/optional", "/absent", "/a~1b/~0key"),
                                max_value_bytes=128, max_total_bytes=256)
    return [{"slot": index, "present": item.present,
             **({"value": item.value} if item.present else {})} for index, item in enumerate(values)]


async def demonstrate():
    original, _, _ = original_reads()
    fixture = scripted_client((HttpStep(original, {"amount": "0.0100", "optional": None,
                                                   "a/b": {"~key": False}}),))
    async with fixture as client:
        return selected_application(await client.execute_with_info(original))


def main():
    print(json.dumps(asyncio.run(demonstrate())))


if __name__ == "__main__":
    main()
