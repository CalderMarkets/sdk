# Agent integration

Prepare offline and inspect the exact request before any explicit send. Use stable caller-owned account/request identities. Neither preparation nor a creation acknowledgment implies a fill. For uncertain writes, read the same original timed handle and let the application decide the next authorized action.

Use a caller-supplied completion predicate with `observe_read` for timed GET polling; select terminal labels from the serving contract rather than guessing. Only successful nonterminal reads lead to another read. Independent read errors/cancellation stop observation without retry, fallback, stop or recovery.

For common request streams, use bounded snapshot callbacks or pull iterators. Serial callbacks finish before another receive. Keep callbacks outside the synchronous Runner and close contexts on early termination. The stream/change helpers expose actual snapshot facts only; no order/report joins or performance synthesis is supported.

Keep protected grants out of argv, render output and persisted review artifacts. CLI `prepare`/`validate` are offline; `read`/`watch` are explicit bounded read paths. There is no CLI financial-send command.
