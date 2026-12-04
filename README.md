# Calder Markets Python SDK

An explicit, account-scoped interface for timed limit requests and original-handle observation. Callers prepare detached immutable JSON, review the exact method/path/body, and choose when to send. There is no automatic write replay.

## Timed request lifecycle

```python
from calder_markets import CalderClient, prepare_operation
from calder_markets.types import PolicyTimed, TimedBody

terms: PolicyTimed = {
    "market_ref": {"symbol": "SOL-USD"}, "direction": "buy",
    "quantity": "0.1000", "limit_price": "100.0000",
    "slice_count": 2, "interval_seconds": 10,
}
body: TimedBody = {"request_key": "caller-limit-7", "configuration": terms}
prepared = prepare_operation(
    "start_timed",
    path_parameters={"account_id": "caller-account"}, body=body,
)
review = prepared.render()  # local only; no credentials or origin

async def submit_and_reconcile(endpoint: str, bearer: str):
    async with CalderClient(endpoint, bearer) as client:
        created = await client.execute(prepared)  # explicit single send
        retained = await client.read_timed("caller-account", "caller-limit-7")
        return created, retained
```

Creating/rendering `prepared` performs no network I/O. The function above is an opt-in integration sketch, not invoked by the snippet. Production execution needs the application's protected endpoint/grant and financial authorization. A creation acknowledgment is not a fill. Following an uncertain send, explicitly read the original account/request key; do not replay or replace it automatically.

The existing timed contract declares 2–20 slices and an interval of 1–3600 seconds. Amount and price stay exact decimal strings. All six public timed controls are required; the SDK does not insert server defaults, reinterpret amounts, choose prices, or run a trading algorithm. Local validation checks JSON structure; financial validity and execution are serving-system responsibilities.

## Inspect before connecting

```sh
calder prepare --operation read_request --input read.json
calder read --operation read_request --account-id caller-account --task timed --request-key caller-limit-7
```

`read.json` contains `{"path_parameters":{"account_id":"caller-account","task":"timed","request_key":"caller-limit-7"}}`. `prepare` is offline. `read` requires protected `CALDER_ENDPOINT` and `CALDER_BEARER_TOKEN`; it accepts only the two named account-bound GET operations. The CLI has no execute/write command. `watch` observes a bounded original-request stream with explicit sample and duration bounds.

## Scope

The finite HTTP contract contains eight HTTP declarations: connection check, timed start, task-qualified read/stop, and four explicit original-receipt recovery actions. Read supports `ordinary_order | market_making | timed`; stop supports `ordinary_order | timed`; streams support `ordinary_order | market_making`. Direct read/stop/stream require an explicit task. The common snapshot stream is a separate WebSocket path. Neither recovery nor stop occurs as a cleanup side effect.

Use `CalderSyncClient.execute(prepared)` for same-thread synchronous access. It owns one persistent async client/Runner, rejects reentrancy and running-event-loop use, and closes resources explicitly. Async clients require `async with`; sync snapshot iterators require `with`.

## Integration material

- [Quickstart](docs/quickstart.md) and [API routes](docs/api.md)
- [Architecture and ownership](docs/sdk-architecture.md)
- [Compatibility and serving boundary](docs/compatibility.md)
- [Hosted tools](docs/mcp.md)
- [Agent integration](docs/agent-guide.md)
- [Timed terms](examples/typed_configuration.py), [synthetic lifecycle](examples/offline_workflow.py), [same-thread read](examples/sync_workflow.py), [bounded callbacks](examples/consume_snapshots.py)
- [HTTP contract](contracts/openapi.json) and [snapshot contract](contracts/responses.schema.json)

## Development

Python 3.11+; the sole runtime dependency is pinned `aiohttp==3.14.4`.

```sh
python -m pip install '.[dev]'
python -m mypy
python -m pytest -q
python -m build --no-isolation
```

Install the development dependencies, then run typechecking and tests after changes. Tests use synthetic data and loopback servers; no service credentials are needed. Build the distributions and run the package checks to verify isolated imports and the timed prepare/review/execute/read lifecycle in fresh environments:

```sh
python tests/test_distribution.py --consumer dist
python tests/test_distribution.py --sdist-consumer dist
```

The distribution checks use `CALDER_WHEELHOUSE` for locally available dependency wheels and `CALDER_NETWORK_GUARD` for the child-process loopback guard. The workflow prepares both before running these commands. Wheel checks install the built package outside the checkout; source-distribution checks rebuild the extracted archive and run its shipped tests and installed consumer.

## License

Apache-2.0. See [LICENSE](LICENSE).

## Mixed original reads and offline application integration

Use `calder check-reads --input reads.json` to admit a complete finite manifest
offline, then explicitly choose bounded `collect` or `follow`. Default JSONL
contains local per-position metadata, not whole response bodies. Optional bounded
scalar selection supports missing/null distinction and first/change/terminal
observations with application-owned completion policy.

The [coordinated-read guide](docs/coordinated-reads.md) covers flags, scalar
budgets, sync ownership and exact finite fixtures. Run the fully synthetic
same-real-client application without endpoint credentials:

```sh
python -m examples.sync_offline_application
```

It collects common/timed originals, follows selected scalar changes, closes a
common-stream group early and performs an explicit retained read using the same
borrowed `CalderSyncClient` using its normal production constructor.
