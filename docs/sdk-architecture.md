# SDK architecture

```mermaid
flowchart LR
  A[Caller timed terms] --> P[prepare_operation]
  P --> F[Immutable PreparedOperation]
  F --> R[Detached render review]
  F --> E[Explicit client.execute]
  E --> T[Single-origin transport]
  T --> S[Hosted serving system]
  S --> G[Original account/key GET]
```

The package is a transport and request-lifecycle interface, not an execution engine. Timed-limit terms, canonical operation identity, exact JSON serialization and original-handle reconciliation are its public boundary. The hosted system owns financial admission, risk policy, scheduling, settlement and persisted state. No private engine implementation is included.

The transport keeps HTTPS origin/bearer scope, disables environment proxy inheritance and connection retry, rejects redirects, and sanitizes dependency failures. Caller cancellation propagates; writes are not replayed. Prepared responses can have a delivered decompressed-byte ceiling and detach JSON once. Synchronous copy/decoding cannot be preempted by an I/O timer.

The sync bridge owns a persistent Runner on one thread; it rejects running-loop entry and reentrant calls. Snapshot consumers use explicit duration/sample bounds, original-key correlation, pull backpressure and explicit cleanup. No timeout scope spans a yielded sample. Completion at the sample bound precedes a timeout on late resumption. The change selector records present/absent/null facts over declared snapshot roots, without report analytics or inferred relationships.

The immutable operation catalogue is sourced from the same contract shipped in the wheel. Unsupported operation IDs cannot be prepared or executed. Generic JSON serialization alone provides no network authoring route.

Coordinated readers share one private finite task owner. Finite collection keeps
input order while admitting bounded concurrent requests; progressive reads and
common-stream groups deliver ready indexed facts under pull pressure. All reuse
native preparation, single-send transport, parsing, correlation and teardown.
Per-client synthetic fixtures override only the private session factory and
exercise those same boundaries without replacing production session behavior.
