# Quickstart

1. Construct `PolicyTimed` terms and a `TimedBody` with your own stable request key. Preserve quantity and limit_price as strings; provide market_ref.symbol, direction, slice_count and interval_seconds explicitly.
2. Call `prepare_operation("start_timed", path_parameters={"account_id": account}, body=body)`.
3. Inspect `prepared.render()`. The immutable operation keeps detached JSON bytes; editing original inputs or a rendered copy cannot edit the prepared terms.
4. Only with explicit execution authority, open `CalderClient` and call `await client.execute(prepared)` once.
5. Reconcile via `await client.read_timed(account, original_key)`. An uncertain write is not authorization for a second write.

`CalderSyncClient` accepts the same prepared operation through `execute`/`execute_with_info`. For a sync read, prepare the timed GET and execute it through the same interface.

`python -m examples.typed_configuration` prints synthetic timed terms. `python -m examples.offline_workflow` uses a prearranged local mock transcript; it never connects to a service. `examples.sync_workflow` and `examples.consume_snapshots` default to offline route inspection, with explicit read/observe flags for connecting.

Preparation is structural, not financial validation. The timed schema declares slices2..20 and interval1..3600 seconds; supply all required terms. The server owns admission, risk checks and execution. The application owns account/grant selection and funds authority.
