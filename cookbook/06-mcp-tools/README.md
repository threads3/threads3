# 06-mcp-tools — MCP 工具

进程内起一个 Streamable-HTTP MCP 服务器（`internal/mcptest`），`mcp.Connect` 连上后 `mcptool.FromServer` 把远端工具注册进引擎，Agent 直接调用。

运行：`go run ./cookbook/06-mcp-tools`（`-live` 用真实供应商）。
