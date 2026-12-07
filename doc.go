// Package threads3 is the root documentation package for the threads3 Go
// agent framework (module github.com/threads3/threads3).
//
// The core layering is log → durable → agent → deep. Package log stores
// append-only branched thread histories; durable replays deterministic Go
// workflows; agent implements the durable tool-calling loop and onion
// middleware; deep assembles the batteries-included agent. Package flow
// covers declarative state machines and ext assembles extensions.
//
// Supporting packages include schema, model, tool, policy, sandbox, backend,
// netguard, vault, security, kv, rag, skills, memory, hooks, mcp, store, assets, evals, and integrations.
// Optional heavy integrations live in independent sub-modules under
// integrations/store, deep/interpreter, rag/pdf, integrations/otel/otelsdk,
// and integrations/sandbox/modal.
package threads3
