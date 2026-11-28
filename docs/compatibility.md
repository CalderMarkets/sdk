# Compatibility and serving boundary

The finite [HTTP contract](../contracts/openapi.json), [hosted tool declarations](../contracts/mcp-tools.json) and [snapshot schema](../contracts/responses.schema.json) describe the supported HTTP, MCP and stream request and response shapes. Check these against the serving system when integrating; the SDK does not negotiate server versions.

Decimal strings are not normalized. Omission and explicit null remain different. Local structural checks do not apply numeric financial policy or insert defaults. Timed terms preserve the existing slices and seconds declaration; consumers must supply supported terms and the server must enforce its existing admission rules.

Prepared operations retain no bearer or origin. Keep the client/grant account scope consistent with the original request. Check the installed package and application against the serving contract. Unknown operation IDs and unsupported input shapes fail local validation before transport; the SDK does not convert them or silently submit them.

## Coordinated reads

The finite terminal commands and scalar utilities compose the seven
HTTP operations and common-request streams. These client-side compositions use
the declared financial schemas and normal client constructors, preserve one-send
behavior and require no additional hosted tools or runtime dependencies. Common-stream observation stays separate from timed reconciliation.
Original uncertain-write handling still performs exactly one explicit submission,
then a caller-selected read of that original identity.

Synthetic fixtures retain strict positional HTTP matching by default. Optional
exact-key conversations change only fixture admission order across distinct
keys. All required slots are still checked; caught normalized errors cannot
erase sticky mismatches. Raw body mode shares the existing byte-limited reader
and completion cache, with one deadline across entry/body delivery.

The synchronous fixture is a testing-only ownership path for the same real
public client. It uses one Runner and preserves production thread/reentry guards.
Iterator adapters close before the fixture/session, then the Runner. Manual
close retains pending final assertions without rerunning resource teardown.
A failure to establish resource/loop closure remains visible through closed=false.

Source-level synthetic tests exercise controlled responses; installed-wheel and
extracted-sdist checks verify packaging and imports. Native aiohttp wire tests
exercise socket behavior separately. Applications must also check compatibility
with the serving system they use.
Example imports are inert. Offline synthetic examples require no credentials;
retained-read examples connect only through their explicit opt-in modes.
