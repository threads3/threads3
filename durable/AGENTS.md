# durable package notes

`durable` is the replay execution layer directly above `log`; it must not import `tool`, `deep`, `store`, `agent`, `flow` or integration packages.

## Invariants

- Workflow code must be deterministic between durable operations. Operation keys are ordinal-based (`scope/name#n`), with `n` counting every generated Step/Go/Effect/Child declaration in that scope; operation names never contain `/` or `#`. `Go` allocates its key synchronously and writes a `go` marker at declaration time. A retried Step restores the ordinal counters of its nested scope before the next attempt, so recorded nested operations are reused rather than duplicated.
- `Step`/`StepEntries` results/errors, `Await` prompts/answers, `Effect` lifecycle, child-thread bindings and version pins are reconstructed only from the current branch. Snapshot state is a serialized index of that history, never Go continuation state. Positions derived from keys are checked before executing an operation, so a renamed operation is rejected before replacement side effects run. Nested operations inside a step use the step-scoped context recovered with `FromContext` (timeout wrappers must not lift them to the parent scope).
- Appending a record and folding the in-memory history are serialized. `StepEntries` uses the same append batch for caller-supplied entries plus the step record, so a process-local cache hit is forbidden because it cannot reconstruct those entries. A snapshot belongs to the same append batch as the commit it describes.
- `Effect` start records always flush before the side effect runs. A started-but-unfinished effect must pause as outcome-unknown; never silently rerun it.
- `Resume` writes its answers in one all-or-nothing batch. `Reconcile` is likewise one validated entry. Neither decides workflow semantics beyond writing the log record.
- User goroutines are tracked through `Future`; unwaited errors and pauses are surfaced at the end of the workflow. Do not let a goroutine write directly to the store.
- `WithCallbacks` registers read-only observers for actual step-body executions. Memoized replay must not re-deliver them; callback panics/exporter failures are isolated and never change workflow semantics.
- Framework, storage, cancellation and nondeterminism failures are tagged internally as system errors. Only errors produced by workflow code may be memoized as a child/step outcome; transient infrastructure failures must remain retryable. Step/effect preparation runs only for fresh execution, is not memoized, and an effect preparation failure leaves no started record.

## Testing

`durabletest.Run` is the store-independent contract. It assumes a workflow can be re-executed after an injected append failure against the same underlying store and checks exact-once effects plus deterministic replay. Keep it offline and generic over `log.Store`.
