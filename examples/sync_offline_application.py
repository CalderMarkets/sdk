"""One ordinary synchronous app: collect, value changes, streams, retained read."""
from examples.typed_configuration import receipt_for, error_receipt
import json
from calder_markets import CalderSyncClient, RequestOptions
from calder_markets.testing import (BodyChunk, RawBody, HttpConversation, HttpStep,
                                    CommonStreamScript, StreamFrame, scripted_sync_client)
from examples.collect_originals import original_reads
from examples.follow_originals import selected_by_application
from examples.group_common_streams import frame
from examples.observe_read_values import event_fact
from examples.sync_collect_originals import collect_application
from examples.sync_group_common_streams import group_application


def run_application(client, originals):
    """Borrow the exact public production interface; own no loop or fixture."""
    options = RequestOptions(1, 65536)
    collection = collect_application(client, originals, concurrency=2, timeout=2, options=options)
    changes = []
    with client.observe_read_values(originals, pointers=("/intent/terms/quantity",), done=selected_by_application,
                                    interval=0.01, concurrency=2, timeout=2, max_samples=8,
                                    max_value_bytes=64, max_total_bytes=128, options=options) as events:
        for event in events:
            changes.append(event_fact(event))
    grouped = group_application(client, (("example-account", "ordinary_order", "original-a"),
                                         ("example-account", "ordinary_order", "common-c")), originals[0],
                                failure_policy="isolate")
    return {"collection": collection, "changes": changes, "grouped": grouped}


def demonstrate():
    a, b, _ = original_reads()
    owner = scripted_sync_client(http_conversations=(
        HttpConversation((HttpStep(a, receipt_for(a ,quantity="0.0000")), HttpStep(a, receipt_for(a ,quantity="0.0100")),
                          HttpStep(a, receipt_for(a ,quantity="0.0200")),
                          HttpStep(a, receipt_for(a ,quantity="0.0200", worker="completed")),
                          HttpStep(a, raw=RawBody((BodyChunk(json.dumps(receipt_for(a)).encode()),))))),
        HttpConversation((HttpStep(b, raw=RawBody((BodyChunk(b'invalid-json'),))),
                          HttpStep(b, error_receipt(), status_code=403))),
    ), common_streams=(
        CommonStreamScript("example-account", "ordinary_order", "original-a", (StreamFrame("text", frame("original-a")),)),
        CommonStreamScript("example-account", "ordinary_order", "common-c", (StreamFrame("text", frame("common-c")),)),
    ))
    with owner as client:
        if type(client) is not CalderSyncClient:
            raise AssertionError("Application did not receive the real sync client")
        result = run_application(client, (a, b))
    owner.assert_complete()
    return {**result, "closed": owner.closed, "calls": owner.calls}


def main():
    print(json.dumps(demonstrate()))


if __name__ == "__main__":
    main()
