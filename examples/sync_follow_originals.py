"""Caller Python policy, terminal delivery and explicit same-thread early close."""
import json

from calder_markets import CalderClientError
from examples.follow_originals import selected_by_application
from examples.sync_collect_originals import open_client, settings


def follow_application(client, originals, *, done, concurrency, timeout, options, stop_after=8):
    facts = []
    with client.monitor_reads(originals, done=done, interval=0.1, concurrency=concurrency,
                              timeout=timeout, max_samples=8, options=options) as samples:
        for sample in samples:
            outcome = sample.outcome
            # Body executes outside Runner; done executes inside its busy loop.
            facts.append({"index": outcome.index, "number": sample.number,
                          "available": not isinstance(outcome.value, CalderClientError)})
            if len(facts) == stop_after:
                break
    return facts


def main():
    args, originals, options = settings("observe")
    if not args.observe:
        print(json.dumps({"plan": "follow", "reads": len(originals), "sends": 0}))
        return
    with open_client() as client:
        result = follow_application(client, originals, done=selected_by_application,
                                    concurrency=args.concurrency, timeout=args.timeout, options=options)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
