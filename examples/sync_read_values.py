"""The same value-event application policy through the native sync owner."""
import json
from calder_markets.testing import scripted_sync_client
from examples.collect_originals import original_reads
from examples.follow_originals import selected_by_application
from examples.observe_read_values import event_fact, histories


def demonstrate():
    a, b, _ = original_reads()
    fixture = scripted_sync_client(http_conversations=histories(a, b))
    facts = []
    with fixture as client:
        with client.observe_read_values((a, b), pointers=("/intent/terms/quantity",), done=selected_by_application,
                                        interval=0.01, concurrency=2, timeout=2, max_samples=8,
                                        max_value_bytes=64, max_total_bytes=128) as events:
            for event in events:
                facts.append(event_fact(event))
    return {"events": facts, "closed": fixture.closed}


def main():
    print(json.dumps(demonstrate()))


if __name__ == "__main__":
    main()
