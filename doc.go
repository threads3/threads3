// Package threads3 is the root documentation package for the threads3 Go
// agent framework (module github.com/threads3/threads3).
//
// threads3 builds durable AI agents across three composable layers on one
// checkpointed state-graph engine:
//
//   - Layer 3 — package deep (github.com/threads3/threads3/deep):
//     Batteries-included agent in one call (planning, filesystem backends,
//     sync/async/remote sub-agents, summarization, skills, memory, MCP,
//     human-in-the-loop approvals, and harness profiles).
//   - Layer 2 — package agentkit (github.com/threads3/threads3/agentkit):
//     Tool-calling agent loop with checkpointed middleware hooks, structured
//     outputs, permission-restricted middleware (Restrict), prebuilt governance
//     middleware (agentkit/prebuilt), multi-agent teams (agentkit/multi),
//     HTTP+SSE serving (agentkit/agenthttp), and evaluations (agentkit/evals).
//   - Layer 1 — package kernel (github.com/threads3/threads3/kernel):
//     Durable Pregel state graphs (StateGraph[S]), functional workflows
//     (NewEntrypoint / NewTask), subgraphs, node caching, durable timers and
//     event waits, side-effect reconciliation (BeginEffect), time-travel forks,
//     and an embedded debugger UI (kernel/inspect).
//
// Supporting packages include schema, model, tool, policy, sandbox, backend,
// netguard, graph/kernelgraph, rag, skills, memory, hooks, mcp, mcp/mcpserver,
// store, and integrations/model/provider.
//
// # Optional Sub-Modules
//
// The core module depends only on jsonschema/v6 (in-memory checkpoints by
// default). Heavy database drivers, sandboxes, and runtimes live in
// independent sub-modules:
//
//   - github.com/threads3/threads3/kernel/checkpoint/sqlite
//   - github.com/threads3/threads3/integrations/store/sqlite
//   - github.com/threads3/threads3/integrations/store/postgres
//   - github.com/threads3/threads3/integrations/store/mysql
//   - github.com/threads3/threads3/deep/interpreter
//   - github.com/threads3/threads3/rag/pdf
//   - github.com/threads3/threads3/integrations/otel/otelsdk
//   - github.com/threads3/threads3/integrations/sandbox/modal
//
// See README.md, docs/guides.md, docs/deep-middleware.md, and cookbook/ for
// runnable examples and production patterns.
package threads3
