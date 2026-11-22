# 06-mcp-tools — MCP tools

An in-process Streamable-HTTP MCP server (`internal/mcptest`): `mcp.Connect` connects to it, `mcptool.FromServer` registers its tools with the engine, and the agent calls them.

Run: `go run ./cookbook/06-mcp-tools` (`-live` uses a real provider).
