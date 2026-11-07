# kernel/checkpoint — agent notes

Savers for kernel threads. Read `../AGENTS.md` (kernel) first.

- `Saver` (Put / Get ("" = latest by insertion order) / List / PutRecord / Records / DeleteThread), `Memory`; `checkpoint/sqlite` (modernc, WAL, one connection); `checkpointtest.Run` is the contract suite every saver must pass. Optional capabilities: `Committer` (OnCommit hooks in the record's tx), `Locker` (cross-process thread lock).

## Store-backed threads (P3a)

- `store.Tx.Kernel()` (`store.KernelTx`): tables `kernel_checkpoints` (scope, thread_id, seq, id, body JSON; latest = max seq) and `kernel_records` (scope, thread_id, checkpoint_id, task_id, seq per task, kind, data) — SQLite v10, PostgreSQL v8, MySQL v5; `kernel_leases` (scope, thread_id, owner, expires_ms) — SQLite v11, PostgreSQL v9, MySQL v6. SQLite and MySQL share `internal/kernelsql` (DDL + `?` SQL; `Tx.InsertIgnore` = the dialect's insert-or-ignore verb); PostgreSQL has `integrations/store/postgres/kernel.go`. Records come back ordered per task (`ORDER BY task_id, seq`): the kernel only relies on per-task order.
- `storesaver.New(st, scope, opts...)`: `checkpoint.Saver` over a store, partitioned by scope; implements `checkpoint.Committer`, so `kernel.OnCommit[store.Tx](ctx, fn)` hooks run in the transaction that records the task's result (rolled back together; a failed hook fails the task and it runs again; a saver without transactions refuses OnCommit) — `commit_test.go`, storetest `Kernel` + `KernelCommitHooks` (run on PG/MySQL by the scripts).
- deep/agentkit on PostgreSQL: `deep.WithStore(pgStore, scope)` (= `WithCheckpointer(storesaver.New(...))`).

## Thread locking (multitask)

Reference: LangGraph OSS leaves concurrent invocations of one `thread_id` undefined (PostgresSaver has no lock); per-thread serialization and the "double texting" strategies (enqueue default, reject → 409, interrupt, rollback) live in LangSmith's Agent Server, "not available in the LangGraph open source framework" (docs.langchain.com/langsmith/double-texting). Here the library does it:

- `kernel.WithMultitask(MultitaskEnqueue|MultitaskReject)` (agentkit/deep `WithMultitask`); interrupt/rollback are the runtime engine's `SubmitRequest.Multitask`. `Stream`/`UpdateState` take the in-process lock (`TryLock` for reject), then the saver's when it implements `Locker`; errors `kernel.ErrThreadBusy`, `kernel.ErrLeaseLost` (= the checkpoint ones).
- `storesaver` locks with a lease row per thread (`store.KernelTx.Lease/HoldsLease/ReleaseLease`; caller-clock millis, so host clock skew must stay ≪ ttl), default ttl 30 s (`WithLeaseTTL`), renewed every ttl/3; waiting polls 20 ms → 1 s. Losing the lease (taken over, or unrenewable for a whole ttl) cancels the invocation's context with cause `ErrLeaseLost`, and every saver write (`Put`, `PutRecordWith` incl. OnCommit hooks, `DeleteThread`) checks `HoldsLease` in its own tx — a stalled holder never commits after a takeover.
- `WithoutLeases()` turns it off; the runtime's savers (`kernel-loop`, `kernel-workflows`) use it — one thread per run, serialized and fenced by run claims + `OwnerEpoch`.
- Tests: `kernel/concurrency_test.go` (reject in process), `storesaver/storesaver_test.go` (two savers = two processes: reject, enqueue waits, takeover refuses writes, renewal notices takeover), `deep` `TestMultitaskRejectAcrossAgentsSharingAStore`, storetest `KernelLeases` (all backends).
- Not covered: the default `checkpoint/sqlite` file saver (deep's `deep.db`) is not a Locker — share threads across processes through `deep.WithStore`.
