# Choosing a layer, store, and deployment

threads3 is a standalone Go framework. Start by embedding it in your process. Add a service only when other processes need to invoke or observe your agents.

| Scenario | Start with | Thread store | Deployment |
|---|---|---|---|
| Quick prototype or a single tool-driven turn | `deep.New` or `deep.Open` | In memory (default; lost on process exit) | In process |
| Conversational agent that must recover after a restart | `deep` with `deep.WithSessionStore` | SQLite for one host; PostgreSQL if replicas need shared state | In process |
| Deterministic business workflow with explicit states and routes | `flow.StateGraph` | SQL thread log | In process |
| Custom orchestration with side effects, waits, or child work | `durable.Run` with `durable.Step`, `durable.Await`, and `durable.Effect` | SQL thread log | In process |
| Multi-agent delegation, handoffs, or routing | `team` | SQL thread log shared by the participating agents | In process |
| Self-hosted, multi-tenant HTTP service | Optional `x/serve` service layer (prototype) | PostgreSQL for the thread log and a separate SQL run queue | Multiple replicas, with host-provided tenant/auth and quota policies |

Use `agent.New` when you want the durable model/tool loop without `deep`'s built-in file tools, planning, and context management. If you assemble serializable `agent.Definition` values rather than configuring agents directly in Go, [`deep/host`](../deep/host) assembles those definitions into harnesses using the host's models, tools, and other strategies.

For a single-process deployment that only needs file-backed thread persistence, JSONL is an alternative to SQL. A persistent log lets execution resume; it does not make arbitrary external effects exactly-once. Plan for idempotency and reconciliation of unknown outcomes. An HTTP deployment also needs its own authentication and operational controls; `x/serve` defaults to an in-memory queue, and its built-in quota is process-local. See the [developer guides](guides.md) for persistence, leases, side-effect safety, and REST/SSE setup, and [API stability](stability.md) before depending on evolving surfaces.

## Workflow boundaries

- `durable` runs replayable Go functions with explicit steps, effects, and awaits. Choose it when Go control flow is the right abstraction and you need control over replay boundaries.
- `flow` adds typed state graphs on top of `durable`. Choose it when named nodes, reducers, and conditional routes make the workflow easier to reason about.
- `team` adds delegation, same-thread handoffs, and multi-agent recipes such as sequential, parallel, and supervisor workflows. Choose it for agent roles and coordination, not as a replacement for the graph or replay primitives. See [Multi-agent teams](team.md).

## Retrieval boundaries

- `rag` is the straightforward path for loading and splitting documents and searching a `kv`-backed index using lexical, vector, or hybrid retrieval.
- `x/rag` provides portable loader, transformer, embedder, indexer, retriever, and reranker contracts plus a durable incremental indexing pipeline. Choose it when you need interchangeable components or a vector database adapter. The adapters in [`rag/component.go`](../rag/component.go) let you reuse existing `rag` loaders, splitters, and indexes behind those contracts. See [Retrieval components](rag-components.md).
