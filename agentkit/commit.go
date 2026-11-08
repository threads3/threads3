package agentkit

import (
	"context"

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
	// Messages are the messages the step appends (the reply; the tool
	// result message).
	Messages []schema.Message
	// Call and Result are set for a tool step.
	Call   *ToolUse
	Result *tool.Result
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

// project registers the step's commit hook (no-op without WithCommit).
func (a *Agent) project(ctx context.Context, cm Commit) {
	if a.cfg.commit != nil {
		a.cfg.commit(ctx, cm)
	}
}
