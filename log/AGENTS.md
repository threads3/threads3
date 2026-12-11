# log — agent notes

Append-only, tree-structured thread log: conversation entries, durable execution records and every derived view share one event log. Read `../AGENTS.md` first. Imports only `schema` and `model` (`internal/layering` pins it).

- `entry.go` — `Entry{ID, Parent, PrevHash, Seq, Time, Type, Data}`; `Type[T]` (`New`/`MustNew`/`Decode`/`Is`). Process-wide registry: conversation types (`Message`, `Injected`, `System`, `Model`, `Compaction`, `ContextEdit`, `BranchSummary`, `Label`, `TurnStart`/`TurnEnd`, `ToolDispatch`, `Usage`), execution records (`Step`, `Go`, `Await`, `Resume`, `Effect`, `Reconcile`, `Child`, `VersionChange`, `Snapshot`) and `Register[T]` for namespaced extensions. Invalid or undecodable data is refused on Append; stores do not validate on load because a reader may lack an extension.
- `state.go` — per-handle log state. `prepare` validates a batch without adding it (all-or-nothing): parent must be the leaf, data compacted, ids unique, seq/time fixed, `prev_hash` recomputed; `checkRefs` validates branch-local edit/label/compaction/turn/resume/effect references.
- `audit.go` / `audit_store.go` — canonical plaintext SHA-256 chain helpers, ed25519 checkpoints, verification/export, and `CheckpointingStore` for periodic anchors.
- `store.go` — `Store` (Create/Open/Stat/List/Delete), `Handle` (Read/Len/Leaf/SetLeaf/Append/Flush/Close), optional `RangeReader` for stores that can serve contiguous ranges without materializing a whole-log handle, `All`, `Fork`.
- `memory.go` — in-memory store; handles sync lazily.
- `jsonl.go` — JSONL generations under `dir/<id>/session.v<N>.jsonl` plus flock. Append writes each atomic batch as one format-v2 array line; Flush fsyncs. Readers migrate older generations in memory; writers publish migrated generations atomically. Torn final frames are truncated by writers, other corruption is `ErrCorrupt`.
- `sqlstore.go` — SQL store over `database/sql` (`SQLDDL`, dialect rebinding). Historical table names `kernel_sessions`, `kernel_session_entries` and `kernel_leases` are intentional deployed-data compatibility. One lease row per thread is the cross-process write ownership check; every append re-checks it (`ErrOwnershipLost`).
- `view.go` — `Path`, `BuildView`, `Load`, `Interrupted`, `Closers`. Latest compaction replaces entries before `FirstKept` with its summary and optional system snapshot; latest context edit per target wins; `BuildView` is the model-visible conversation projection.
- `projection.go` / `advance.go` — pure projections and incremental tracked projection helpers. Projection folds must not mutate entries or depend on outside state.
- `logtest/` — store contract and projection purity suite. Run it for every store change.

`session/` remains only as a type-alias compatibility facade for the pre-rename API; do not add new API there. New execution records are defined only here.
