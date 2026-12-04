# Hosted tools

`contracts/mcp-tools.json` distributes exactly three selected hosted declarations:
`start_timed_order`, `read_request`, and `stop_request`. Timed start requires the
caller request key and complete public configuration. Read requires explicit
`ordinary_order | market_making | timed`; stop requires `ordinary_order | timed`.
The former timed read/stop aliases are represented by task-qualified tools.

This package documents those declarations and does not run a local MCP runtime.
HTTP connection/recovery and ordinary-order/market-making streams remain separate
SDK interfaces. Check the serving system's discovery and obtain the required
account and financial authorization before invoking hosted tools.
