# 05-sub-agents — sub-agents

The parent agent delegates work to a named sub-agent with the `task` tool (`Definition.SubAgents` allowlist + the `Config.SubAgents` definitions); each sub-agent is a durable run of its own, and the output prints the parent/child run tree.

Run: `go run ./cookbook/05-sub-agents` (`-live` uses a real provider).
