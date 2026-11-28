# Hosted tools

`contracts/mcp-tools.json` distributes the hosted declarations for `read_mandate`, `stop_mandate`, `submit_timed`, `read_timed`, and `stop_timed`. These names and input schemas describe the supported tools. Use them to inspect the hosted interface; this package does not run a local MCP server. Check the serving system’s discovery response for available tools.

HTTP connection/recovery operations and the common snapshot stream are accessed through the SDK's HTTP and stream interfaces, separately from the declared MCP tools. The hosted tool implementation is private and owned by its operator. Verify hosted discovery and obtain the required account and financial authorization before invoking supported operations.
