# Coordinated original-key reads

Prepare the original operations with `prepare_operation`, then borrow an open
`CalderClient`. All inputs are explicit finite sequences; duplicates retain
separate indices. These adapters use the existing common/timed read routes.

## Finite results

`await collect_reads(client, operations, concurrency=2, timeout=10, options=None)`
returns an ordered tuple of `ReadOutcome(index, value, attempted)`.
`value` is the existing `ExecutionResult` or a safe `CalderClientError`.
Connection-check GETs are also accepted. All input validation precedes I/O.

An individual request failure occupies its own result slot and is not retried.
At the group deadline, accepted results remain; pending and unstarted inputs
receive `CalderPollingTimeout` with their respective attempted flag. A request's
own shorter timeout remains an ordinary per-input `CalderTimeoutError`.
Cancellation and programmer errors propagate after owned work closes.

## Intermediate observations

```python
async with monitor_reads(
    client, originals, done=my_application_done, interval=1,
    concurrency=2, timeout=30, max_samples=20,
) as samples:
    async for sample in samples:
        consume(sample.outcome.index, sample.number, sample.outcome.value)
```

`done(index, ExecutionResult)` must synchronously return an actual bool.
Each success is delivered, including the one selected by the predicate.
A selected success or one safe failure retires only that input. Successful
nonterminal reads repeat at the supplied interval; failed reads never repeat.
Connection-check is excluded because it does not identify an original request.

## Concurrent common streams

```python
async with group_request_snapshots(
    client, [(account, "ordinary_order", original_a), (account, "market_making", original_b)],
    timeout=30, max_snapshots=20, failure_policy="isolate",
) as events:
    async for sample in events:
        consume(sample.index, sample.value)
```

Values are native parsed `RequestSnapshot` objects or safe errors. `isolate`
retires only an identity with an opening/receiving/parsing/correlation failure;
`fail_fast` closes all owned streams before raising that error. Ready siblings
can deliver while another handshake remains pending. These are common request
streams, independent of timed-read reconciliation. A closed/invalid stream is
an error, not an invented terminal event.

## Ownership and synchronous use

Use the context even when breaking early. Context exit closes owned tasks and
streams, never the borrowed client. Each admitted input holds at most one ready
result; there is no producer history behind a paused consumer. Consumer time
counts toward the absolute deadline, but processing a delivered value is not
canceled by a background timer. A late next demand raises rather than emitting
stale success; known exhaustion or the sample cap ends normally.

`CalderSyncClient.collect_reads`, `.monitor_reads` and `.group_request_snapshots`
reuse the same implementations. Iteration requires a `with` block. Values and
consumer bodies run outside the Runner. The monitor's `done` predicate runs
inside the busy Runner: it cannot reenter the same sync client or return an
awaitable. Existing `consume_request_snapshots` callbacks remain outside it.

## Isolated integration fixtures

`calder_markets.testing` provides `scripted_client`, `HttpStep`,
`CommonStreamScript`, `StreamFrame` and `ScriptMismatch`. Keep the returned
fixture owner; `async with fixture as client` yields a real `CalderClient` at
`https://offline.invalid` with an inert bearer and no live fallback.

Each HTTP step expects an existing prepared operation and exactly one JSON reply, raw body or
closed fault (`disconnect` / `timeout`). `reply=None` means JSON null. Steps are
claimed in exact invocation order before any controlled `asyncio.Event` gate;
gates vary completion order, not matching order. Scripts and replies are frozen
at factory creation. `fixture.calls` contains only immutable method/relative-path
facts for matched attempts. Response limits traverse the normal byte-read path.

Common scripts contain exact account/key pairs and text/closed/error frames.
Text traverses native decoding; explicit stream close abandons its remaining
frames. An unopened script is unused, and receiving beyond a script is a
mismatch. `fixture.assert_complete()` checks strict use without requiring an
active client to be closed. Normal exit always checks mismatch/unused scripts
after cleanup, even if application code caught normalized transport errors.
Primary exceptions/cancellation retain precedence and receive a generic note.

Executable examples: `examples.collect_originals`, `examples.follow_originals`,
`examples.group_common_streams`, and `examples.offline_workflow`.
Imports are inert; each example has an explicit `main` entrypoint.

## Terminal mixed read sets

A versioned manifest describes the entire finite input before connecting:

```json
{"version":1,"reads":[
  {"operation_id":"read_request","path_parameters":{"account_id":"sample-account","task":"ordinary_order","request_key":"common-original"}},
  {"operation_id":"read_request","path_parameters":{"account_id":"sample-account","task":"timed","request_key":"timed-original"}}
]}
```

```sh
calder check-reads --input reads.json
calder collect --input reads.json --concurrency 2 --timeout 10 --request-timeout 3 --max-response-bytes 65536
calder follow --input reads.json --concurrency 2 --timeout 20 --request-timeout 3 --max-response-bytes 65536 --interval 1 --max-samples 12
```

`--input -` accepts stdin. `check-reads` is offline and returns only valid/count.
The root and each read have exactly the illustrated keys. The complete manifest
is admitted before environment credential lookup or client construction. Duplicate
read entries retain separate positions; duplicate JSON object keys are rejected.
Ingress is bounded to 64 KiB, 128 reads, depth 16 and 8192 decoded nodes. UTF-8,
constants and extra documents are checked strictly. Depth/node accounting happens
after JSON decoding; it is not a pre-allocation CPU or process-memory bound.

All numerical execution flags shown are required and positive/finite. Collection
also accepts the named connection-check GET. Follow accepts only common/timed
original GETs and uses a fixed false completion predicate: errors retire that
input, while cap/deadline/interrupt stops globally. It does not evaluate server
status names. Empty sets never construct a client.

Default compact JSONL emits only local `kind`, `index`, `attempted`, `ok`,
`status_code`, available `elapsed_seconds`, and a closed safe `error` category
for failures; sample rows also have `number`. No original identity, body or
exception text is included. The last row has `kind=summary`, local
`reason=complete|sample_cap|deadline`, and `delivered/succeeded/failed/unstarted`
counts. Unstarted collection outcomes count as failed and unstarted. Follow has
no unstarted rows. Exit codes: input 2, ordinary item/selection failure 3,
observation deadline 4, interruption 130, broken pipe 0. A request's own timeout
is an item failure, not a group deadline. Deadline takes precedence over earlier
item failures. Partial collection facts are all emitted before exit 4; interrupt
and broken pipe produce no normal summary. Sink failure closes iteration before
the client. A blocking stdout write is not preempted by the observation clock.

## Selected scalar values

```python
values = select_read_values(
    result, ("/intent/terms/quantity", "/references/venue_order_id", "/references/action_id"),
    max_value_bytes=128, max_total_bytes=256,
)
for slot, value in enumerate(values):
    consume(slot, value.present, value.value if value.present else None)
```

`result` is an exact `ExecutionResult`. Select 1–16 distinct nonempty JSON
Pointers, at most 512 UTF-8 bytes and 16 segments each. Escape decoding happens
once (`~1` then `~0`); only exact dictionaries/lists are traversed. Array indices
use full ASCII decimal syntax without leading zeros, signs or append markers.
Object key `01` is legal. Missing traversal is absent; explicit null is present
with value None. Leaves are JSON scalars only. Encoded per-value/aggregate byte
budgets apply to selected output, separately from transport body limits.

`ObservedValue` has a value-free repr and detached `.value` access. Containers,
invalid scalars and output overflows raise `ReadValueSelectionError` with code
`selection`, without pointer/value text. Selector/type/budget errors fail during
preflight. This is addressing of opaque JSON, not a response/status schema.

Add repeatable `--select /intent/terms/quantity` to collect/follow only with explicit
`--max-value-bytes` and `--max-total-bytes`. Successful rows add ordered
`values` objects with `selector_index`, `present`, and `value` only when present.
Present null includes value=null. A projection failure leaves underlying
`ok=true`, adds `selection_error=selection`, counts as one failed row, and never
resends. Without selectors, selection budget flags are invalid.

## First/change/terminal events

`observe_read_values(client, originals, pointers=..., done=..., interval=...,
concurrency=..., timeout=..., max_samples=..., max_value_bytes=...,
max_total_bytes=..., options=None)` is a single-use context/pull iterator over
at most 128 common/timed prepared reads. Its sync counterpart has the same
keywords and requires `with`.

Projection snapshots precede the synchronous actual-bool `done(index, result)`
predicate. The predicate is invoked once for each projectable success; it cannot
change the already detached projection. First success emits every selector,
including all-missing positions. Later unchanged nonterminal samples are
suppressed, but unchanged terminal success is delivered with empty changes.
Numbers and the global sample cap count native samples, including suppressed
ones. A transport/projection error emits one safe error event with
initial=false, terminal=false and no changes, then retires that input. Projection
failure skips the predicate. Predicate exceptions and non-bool/awaitable returns
propagate after cleanup; accidental coroutines are closed.

Events carry index/number/initial/terminal/changes/error, not full bodies or
original identities. Each change carries selector_index and before/after
`ObservedValue`s. Comparison retains one bounded tuple per active input position;
equal original operations at different positions remain separate. State is
cleared at retirement, exhaustion and close. Approximate comparison storage is
input_count × max_total_bytes plus detached before/after event data; in-flight
HTTP data is separately bounded by concurrency and request options. Context entry
starts the native absolute deadline before first demand; consumer body time is
charged on the next pull and is never canceled by a background producer.

## Raw response delivery and exact conversations

`HttpStep` accepts exactly one `reply`, `raw=RawBody(...)`, or pre-response
`fault`. Omitted and JSON null retain their meaning. `BodyChunk` carries either
nonempty exact bytes or a final disconnect/timeout fault, with optional native
started/release Events. `RawBody` freezes at most 256 chunks and 1 MiB of data;
an empty body is immediate EOF, whereas an empty data chunk is invalid.

Each response has one cursor shared by bounded reads and JSON drain. Chunks are
claimed before their gate, partial reads preserve remainder, and JSON is decoded
only after EOF. One absolute deadline covers response entry and all body gates.
A completed cached body is decoded without rereading. Status failure and byte
limit overflow can deliberately abandon unread tails. Mid-body disconnect,
malformed JSON/UTF-8 and overflow normalize to response errors with status;
body timeout retains timeout taxonomy, and caller cancellation propagates.
These synthetic decompressed UTF-8 bytes exercise the SDK response seam. Native
aiohttp MIME/charset and socket behavior is checked separately with loopback wire tests.

The default script remains one strict global invocation-order transcript.
Optionally supply `http_conversations=(HttpConversation((HttpStep(...), ...)), ...)`
to either factory. Every nonempty conversation has one canonical native
method/path/body key. Keys must be distinct across conversations; strict steps
and nonempty conversations cannot be mixed. Object insertion order is irrelevant,
while JSON scalar types, decimal strings and nested omission/null remain exact.
Each key advances independently, synchronously before awaits. Identical concurrent
requests consume slots in invocation order, not by logical task identity.
Cancellation consumes its claimed slot. Every required slot must be invoked;
an opened response's unread tail is not an unused request. Unknown/exhausted keys
remain sticky mismatches even if normalized client errors are caught.

## A real synchronous application offline

```python
from calder_markets.testing import HttpStep, scripted_sync_client
from examples.typed_configuration import receipt_for

owner = scripted_sync_client((HttpStep(original, receipt_for(original)),))
with owner as client:
    run_application(client)  # the real CalderSyncClient, borrowed by the app
owner.assert_complete()
assert owner.closed
```

The owner exposes only synchronous context entry/exit plus `calls`, `closed`,
and `assert_complete`. Inputs freeze before Runner allocation. Factory/entry
reject running event loops; all mutable lifecycle use belongs to the creating
thread. One real sync client, one async fixture entry and one native Runner serve
the application. No loop/thread runs between calls. This testing-only factory is
separate from normal production client construction.

Finalization attempts every registered iterator first, then native fixture/client/
session cleanup and transcript checks, then Runner.close last. `closed` requires
actual native resource and captured-loop closure after terminal finalization;
transcript completion alone does not establish closure. Failed-before-entry inert
objects can report false without an opened resource. Manual client.close performs
the pipeline once. Repeated close is resource-idempotent, and later outer exit
performs no dead-Runner work. A caught mismatch/close fault remains pending for a
normal outer exit; a new body exception after manual close remains primary.

An original CancelledError remains the same primary object. A fresh cleanup
cancellation/KeyboardInterrupt takes precedence over an ordinary body error;
otherwise body primary wins, then mismatch, then first ordinary cleanup fault.
Only a bounded generic incomplete note is attached. Runner's native SIGINT
conversion is retained. See [sync_offline_application](../examples/sync_offline_application.py)
for one app composing collection, selected-value changes, common-stream early
close and an explicit retained read; [conversations](../examples/concurrent_original_conversations.py)
for independent async application tasks. The three sync retained-read recipes
preview offline by default and use the normal configured client only on explicit
`--read`/`--observe`.
