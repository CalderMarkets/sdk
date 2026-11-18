"""First, changed and unchanged-terminal scalar events from two originals."""
import asyncio
import json
from calder_markets import observe_read_values
from calder_markets.testing import HttpConversation, HttpStep, scripted_client
from examples.collect_originals import original_reads
from examples.follow_originals import selected_by_application


def event_fact(event):
    return {"index": event.index, "number": event.number, "initial": event.initial,
            "terminal": event.terminal, "error": event.error is not None,
            "changes": [{"slot": change.selector_index, "present": change.after.present,
                         **({"value": change.after.value} if change.after.present else {})}
                        for change in event.changes]}


async def observe_application(client, originals):
    facts = []
    async with observe_read_values(client, originals, pointers=("/amount",), done=selected_by_application,
                                   interval=0.01, concurrency=2, timeout=2, max_samples=8,
                                   max_value_bytes=64, max_total_bytes=128) as events:
        async for event in events:
            facts.append(event_fact(event))
    return facts


def histories(a, b):
    return (HttpConversation((HttpStep(a, {"amount": "0.0100"}),
                              HttpStep(a, {"amount": "0.0200"}),
                              HttpStep(a, {"amount": "0.0200", "example_done": True}))),
            HttpConversation((HttpStep(b, {}, status_code=403),)))


async def demonstrate():
    a, b, _ = original_reads()
    fixture = scripted_client(http_conversations=histories(a, b))
    async with fixture as client:
        return await observe_application(client, (a, b))


def main():
    print(json.dumps(asyncio.run(demonstrate())))


if __name__ == "__main__":
    main()
