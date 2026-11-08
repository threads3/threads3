package agentkit

import (
	"context"
	"github.com/threads3/framework/model"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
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
}

// WithCommit projects every model and tool step into the host's own
// tables in the same transaction as the step's checkpoint record (the
// engine keeps its messages, calls and events this way): fn runs inside
// the checkpointer's transaction of type Tx (store.Tx for storesaver);
// if it fails, the step is not recorded and runs again. A checkpointer
// without transactions fails the step.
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

// project registers the step's commit hooks (no-op without them).
func (a *Agent) project(ctx context.Context, cm Commit) {
	if a.cfg.commit != nil {
		a.cfg.commit(ctx, cm)
	}
	if fn := a.cfg.after; fn != nil {
		kernel.AfterCommit(ctx, func() { fn(context.WithoutCancel(ctx), cm) })
	}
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
