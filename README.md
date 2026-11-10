# Calder Markets Python SDK

An explicit, account-scoped interface for timed limit requests and original-handle observation. Callers prepare detached immutable JSON, review the exact method/path/body, and choose when to send. There is no automatic write replay.

## Timed request lifecycle

```python
from calder_markets import CalderClient, prepare_operation
from calder_markets.types import LimitTWAPRequest, TimedBody

terms: LimitTWAPRequest = {
    "trading_pair": "SOL-USD", "amount": "0.1000", "price": "100.0000",
    "slices": 2, "interval_seconds": 10,
}
body: TimedBody = {"request_key": "caller-limit-7", "config": terms}
prepared = prepare_operation(
    "submit_timed_v1_accounts__account_id__timed_execution_post",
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

The existing timed contract declares 2–20 slices and an interval of 1–3600 seconds. Amount and price stay exact decimal strings. Omitted connector/side fields remain omitted; the SDK does not insert server defaults, reinterpret amounts, choose prices, or run a trading algorithm. Local validation checks JSON structure; financial validity and execution are serving-system responsibilities.

## Inspect before connecting

```sh
calder prepare --operation read_timed_v1_accounts__account_id__timed_execution__request_key__get --input read.json
calder read --operation read_timed_v1_accounts__account_id__timed_execution__request_key__get --account-id caller-account --request-key caller-limit-7
```

`read.json` contains `{"path_parameters":{"account_id":"caller-account","request_key":"caller-limit-7"}}`. `prepare` is offline. `read` requires protected `CALDER_ENDPOINT` and `CALDER_BEARER_TOKEN`; it accepts only the three named account-bound GET operations. The CLI has no execute/write command. `watch` observes a bounded original-request stream with explicit sample and duration bounds.

## Scope

The finite HTTP contract contains seven operations: connection check, timed submit/read/stop, common request read/stop, and explicit original-receipt recovery. The common snapshot stream is a separate existing WebSocket path. Neither recovery nor stop occurs as a cleanup side effect.

Use `CalderSyncClient.execute(prepared)` for same-thread synchronous access. It owns one persistent async client/Runner, rejects reentrancy and running-event-loop use, and closes resources explicitly. Async clients require `async with`; sync snapshot iterators require `with`.

## Development

Python 3.11+; the sole runtime dependency is pinned `aiohttp==3.14.4`.

```sh
python -m pip install '.[dev]'
python -m mypy
python -m pytest -q
python -m build --no-isolation
```

## License

Apache-2.0. See [LICENSE](LICENSE).
