package agentkit

import (
	"context"
	"github.com/threads3/threads3/model"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Commit is what one model or tool step adds to the thread, handed to a
// projection (WithCommit) inside the transaction that records the step.
type Commit struct {
	Thread string
	// Node is "model", "tools" or "hooks" (messages a before/after hook
	// added, e.g. steered input).
	Node string
	// Replaced: a hook rewrote the history and Messages is all of it.
	Replaced bool
	// Steered are the queued inputs (SteerQueue message ids) this step
	// folded in; a message may carry an ID already stored when the input
	// joined it (its new blocks are appended at the end).
	Steered []string
	// Writes are all state writes of the step (middleware channels too).
	Writes []kernel.Write
	// Messages are the messages the step appends (the reply; the tool
	// result message).
	Messages []schema.Message
	// Call and Result are set for a tool step.
	Call   *ToolUse
	Result *tool.Result
	// Denied: a middleware refused the call (DenyTool).
	Denied bool
	// Replay: the commit is re-delivered from the log during recovery
	// (WithCommitObserver), not produced by a step that just ran.
	Replay bool
	// EntryID is the session entry id of the step's commit record —
	// the commit's identity in the log, the same whether delivered live
	// or replayed. Hosts use it as the idempotency key of their
	// projection cursors. Empty in kernel mode.
	EntryID string
}

// WithCommit projects every model and tool step into the host's own
// tables in the same transaction as the step's checkpoint record (the
// engine keeps its messages, calls and events this way): fn runs inside
// the checkpointer's transaction of type Tx (store.Tx for storesaver);
// if it fails, the step is not recorded and runs again. A checkpointer
// without transactions fails the step.
//
// Deprecated: a kernel-checkpoint projection — session-mode threads use
// WithCommitObserver instead, which is at-least-once rather than
// transactional (the log is the truth, so projections must be idempotent
// and cursor-tracked; see its docs). The transactional guarantee has no
// session equivalent: the projection can never share the log's
// transaction, and exactly-once is the host cursor's job either way.
func WithCommit[Tx any](fn func(ctx context.Context, tx Tx, c Commit) error) Option {
	return func(c *config) error {
		c.commit = func(ctx context.Context, cm Commit) {
			kernel.OnCommit[Tx](ctx, func(ctx context.Context, tx Tx) error { return fn(ctx, tx, cm) })
		}
		return nil
	}
}

// WithAfterCommit runs fn once a step is recorded (after its WithCommit
// transaction committed), e.g. to notify watchers of the rows it wrote.
func WithAfterCommit(fn func(ctx context.Context, c Commit)) Option {
	return func(c *config) error { c.after = fn; return nil }
}

// commitCaptureKey carries the per-task capture buffer of the session
// loop (sloop): commits the nodes build are collected and delivered to
// the commit observer once the step's commit record is durable — the
// kernel's transaction hooks do not exist outside a compiled graph.
type commitCaptureKey struct{}

// project registers the step's commit hooks (no-op without them). In the
// session loop the commit is captured for the commit observer instead:
// the kernel's OnCommit hook would fail the task (ErrNoCommitter).
func (a *Agent) project(ctx context.Context, cm Commit) {
	if buf, ok := ctx.Value(commitCaptureKey{}).(*[]Commit); ok && buf != nil {
		*buf = append(*buf, cm)
	} else if a.cfg.commit != nil {
		a.cfg.commit(ctx, cm)
	}
	if fn := a.cfg.after; fn != nil {
		kernel.AfterCommit(ctx, func() { fn(context.WithoutCancel(ctx), cm) })
	}
}

// WithCommitObserver delivers every commit the session loop records,
// once the step's commit record is durable (unlike WithCommit it never
// shares a transaction with the step — the log is the truth, the
// observer drives a derived projection). Commits of one step arrive in
// task order. A failing fn is noted (middleware_note) and the run
// continues: the log already holds the step, so host projections should
// be idempotent and cursor-tracked, closing any gap on the next delivery
// or from the cursor. In kernel mode the observer never fires (use
// WithCommit / WithAfterCommit); replayed delivery during recovery
// (Replay=true) is planned and not yet implemented.
func WithCommitObserver(fn func(ctx context.Context, c Commit) error) Option {
	return func(c *config) error { c.commitObserver = fn; return nil }
}

// WithoutEffectGuard turns off agentkit's exactly-once guard for side
// effects (kernel.BeginEffect) when the host records dispatches itself
// (the engine's dispatching / unknown / reconcile records).
func WithoutEffectGuard() Option { return func(c *config) error { c.noEffectGuard = true; return nil } }

// WithToolBatches runs a reply's tool calls in batches: batch gets the
// calls still pending (in reply order) and returns how many of the first
// run now, together (at least one). Default: all at once.
func WithToolBatches(batch func(pending []ToolUse) int) Option {
	return func(c *config) error { c.batch = batch; return nil }
}

// WithModels gives middleware a model resolver (Runtime.Models), e.g. for
// routing a call to another model by name.
func WithModels(resolve func(name string) (model.Model, bool)) Option {
	return func(c *config) error { c.models = resolve; return nil }
}

type observerKey struct{}

// WithObserver gives the host every diagnostic a middleware emits through
// Emit (notes, timings, guard traces) synchronously, in the emitting
// call, before the step commits — unlike the stream, which may lag.
func WithObserver(fn func(ctx context.Context, v any)) Option {
	return func(c *config) error { c.observer = fn; return nil }
}

// Emit streams a custom event and hands it to the agent's observer
// (WithObserver), if any.
func Emit(ctx context.Context, v any) {
	if fn, ok := ctx.Value(observerKey{}).(func(context.Context, any)); ok && fn != nil {
		fn(ctx, v)
	}
	kernel.Emit(ctx, v)
}

// WithToolWrapper replaces each tool a middleware provides with wrap(t)
// (a host running tools through its own dispatch: the engine records,
// guards and reconciles them).
func WithToolWrapper(wrap func(tool.Tool) tool.Tool) Option {
	return func(c *config) error { c.wrapTool = wrap; return nil }
}
