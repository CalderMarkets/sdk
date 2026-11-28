# API inventory

The SDK prepares only these declared operations. Unknown operations fail before transport. The packaged contract and repository contract are byte-identical.

| Method | Path | Operation ID |
|---|---|---|
| GET | `/v1/accounts/{account_id}/connection-check` | `agent_connection_check_v1_accounts__account_id__connection_check_get` |
| GET | `/v1/accounts/{account_id}/requests/{request_key}` | `read_v1_accounts__account_id__requests__request_key__get` |
| POST | `/v1/accounts/{account_id}/requests/{request_key}/recovery/{operation}` | `recovery_v1_accounts__account_id__requests__request_key__recovery__operation__post` |
| POST | `/v1/accounts/{account_id}/requests/{request_key}/stop` | `stop_v1_accounts__account_id__requests__request_key__stop_post` |
| POST | `/v1/accounts/{account_id}/timed-execution` | `submit_timed_v1_accounts__account_id__timed_execution_post` |
| GET | `/v1/accounts/{account_id}/timed-execution/{request_key}` | `read_timed_v1_accounts__account_id__timed_execution__request_key__get` |
| POST | `/v1/accounts/{account_id}/timed-execution/{request_key}/stop` | `stop_timed_v1_accounts__account_id__timed_execution__request_key__stop_post` |

## Calling conventions

`CalderClient` exposes `connection_check`, `submit_timed`, `read_timed`, `stop_timed`, `read`, `stop`, `recovery`, `stream`, `execute` and `execute_with_info` plus context/close. Timed submission takes `(account_id, request_key, config)` and shares preparation's recognized schema. Read/stop use the original `(account_id, request_key)`. Recovery also requires an explicit operation (`capture`, `attach`, `read`, `stop`) and a canonical receipt UUID; it does not infer a recovery action.

`PreparedOperation.render()` exposes method/path/query/body without origin or credentials. `RequestOptions` controls per-call timeout and optional delivered response-byte ceiling. JSON null is distinct from omitted body; bodyless operations reject a supplied body. Execution revalidates the recognized operation and does not trust arbitrary rendered methods/paths.

The stream route is `/v1/accounts/{account_id}/requests/{request_key}/stream`. `parse_request_snapshot`, `iter_request_snapshots`, `iter_request_changes` and serial consumers operate on this original-handle snapshot, not account-wide reports. They do not join or synthesize orders, calculate performance, or infer terminal states. Unknown opaque snapshot values remain JSON; named structure is documented in `contracts/responses.schema.json`.

## Coordinated client-side observations

`collect_reads` returns ordered finite read outcomes; `monitor_reads` delivers
intermediate per-input samples with explicit caller retirement; and
`group_request_snapshots` tags existing common streams with explicit sibling
failure policy. See [coordinated reads](coordinated-reads.md) for required bounds,
ownership, sync predicate boundaries and isolated integration fixtures. These
are local compositions of the operation inventory above, not separate endpoints.

## Local scalar interfaces

```python
select_read_values(result, pointers, *, max_value_bytes, max_total_bytes)
observe_read_values(client, operations, *, pointers, done, interval, concurrency,
                    timeout, max_samples, max_value_bytes, max_total_bytes, options=None)
CalderSyncClient.observe_read_values(self, operations, *, pointers, done, interval,
                                    concurrency, timeout, max_samples,
                                    max_value_bytes, max_total_bytes, options=None)
```

The selector returns a tuple of native `ObservedValue`s. Observation returns a
context-owned iterator of frozen `ReadValueEvent(index, number, initial, terminal,
changes, error)`; each `ReadValueChange(selector_index, before, after)` contains
value-safe detached selections. All fields are explicit. Error is either None,
a safe `CalderClientError` or `ReadValueSelectionError(ValueError)` with closed
code `selection`. Predicate/programmer errors propagate. Detailed limits and
first/unchanged-terminal semantics are in [coordinated reads](coordinated-reads.md).

## Synthetic integration factories

Only `calder_markets.testing` exports the fixture interfaces:

```python
BodyChunk(data=OMITTED, *, fault=None, started=None, release=None)
RawBody(chunks)
HttpStep(expected, reply=OMITTED, *, raw=OMITTED, status_code=200,
         fault=None, started=None, release=None)
HttpConversation(steps)
scripted_client(http_steps=(), common_streams=(), *, http_conversations=())
scripted_sync_client(http_steps=(), common_streams=(), *, http_conversations=())
```

Async and sync factories share finite exact matching, call facts, raw response
reading and completeness checks. The sync context yields the exact real
`CalderSyncClient`, not a separate execution interface. The factories have fixed
synthetic origin/inert bearer and never fall back to networking. Their owners
are single-use; retain the owner to inspect `calls`, `closed`, `assert_complete()`.

## Terminal commands

`check-reads`, `collect` and `follow` admit the exact version1 finite manifest.
Collect/follow require concurrency, group timeout, request timeout and response
byte cap. Follow additionally requires interval and total sample cap. Optional
repeatable scalar `--select` requires both selection budgets. The
prepare/validate/read/watch commands have their own declared inputs and bounds.
