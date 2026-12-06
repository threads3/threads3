# x/serve — agent notes

Prototype service kernel and REST/SSE adapter above `agent` / `durable` / `log` (phase 2 week 1). Read `../../AGENTS.md` first. Keep this package independent of `deep` presets and integration implementations (`internal/layering` pins it); callers inject already-built agents, stores and queues.

## Invariants

- Durable execution semantics belong to `agent`/`durable`: the server must not reimplement memoization, replay ownership or effect reconciliation. Runner workers invoke agents and let the log write handle serialize one thread.
- The memory queue is volatile and only a development/default implementation. `SQLQueue` provides durable at-least-once delivery through lease renewal and terminal acknowledgement plus shared operational run rows; exactly-once input submission uses `agent.Input.Key` receipts and exactly-once side effects still come from agent/durable replay. Do not add server-local state as a substitute for durable log records; queued/running metadata is operational and bounded by `Config.MaxRuns`.
- Synchronous `stream=true` requests run in the HTTP request context, so disconnects cancel them. Non-stream/background invocations go through the runner queue.
- SSE cursor ids exist only for persistent `message` events (`agent.Event.Seq`); transient deltas/results have no id. `Last-Event-ID` replays persistent log messages, then starts the new invocation.
- ACP is a trusted local stdio adapter (`ServeACP`) over one registered agent. Its session permission bridge must resume approvals through `agent.Resume`; never execute or reject tools in the adapter. Client-supplied MCP servers are rejected because registered agents are preassembled.
- Preset profiles select surfaces through `Config.Surfaces` before server construction. Do not silently ignore unknown profile rows.
- Thread ids are hierarchical and must be URL-escaped as one path segment (`tenant%2Fuser%2Fthread`). Do not leak a run across threads: every run lookup/cancel checks ownership.
- `/v1/responses`, `/v1/agui/{agent}` and `/v1/a2a/{agent}/...` are compatibility adapters over the same kernel. They must use the server thread log as authoritative history, protocol ids only as protocol/input-key mappings, and must not bypass auth, quota, approval or durable replay semantics. A2A contexts are threads; tasks are individual runner invocations unless a future design explicitly adds durable cross-invocation task state.
- `GET /threads/{id}` projects pending approvals and outcome-unknown effects from branch-local `Await`/`Resume`/`Effect`/`Reconcile` entries. Internal `agent/input/` waits mean ready and are hidden. Mid-step execution cannot be reconstructed purely from the log; use the runner's active state when available and otherwise report `unknown`.
- `/v1/dev` is always opt-in through `SurfaceDev` and is read-only unless `Config.DevWrite` is set. Dev read models are projections from the thread log and must never write execution entries themselves; write operations delegate to the native fork/resume handlers after normal auth. Redaction is recursive key-based best effort, not proof that arbitrary strings contain no secrets.
- Auth and quota are admission surfaces, not durable semantics. `MemoryQuota` is deliberately process-local; distributed deployments need a shared `QuotaPolicy`. Stdio JSON-RPC is a trusted host transport and bypasses HTTP auth; WebSocket JSON-RPC authenticates during upgrade. Never weaken thread namespace checks for authenticated remote callers.

## Testing

Keep tests offline with `integrations/model/fake` and `httptest`. Cover REST lifecycle, approval resume, cancellation of queued work, fork metadata, pagination, SSE replay, duplicate lease execution, keyed input retry, shared run states, SQL lease expiry/renewal/cancellation, tenant isolation/scope enforcement, quota admission, webhook templating, and JSON-RPC stdio/WebSocket round trips. Dev API tests cover opt-in behavior, tenant isolation, write gating, tree/context/model I/O/usage and key redaction. SQL integration tests live in `integrations/store/sqlite` so the main module links no SQLite. No real home directory or network.
