package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// EventGraphNodeRetry records a retried node attempt (design 22 F1):
// {step_key, node, attempt, error, delay_ms}.
const EventGraphNodeRetry = "graph.node_retry"

// graphAttemptKey carries a node's attempt number to the executors that
// derive identities from the step (agent child runs).
type graphAttemptKey struct{}

func graphAttempt(ctx context.Context) int {
	if a, ok := ctx.Value(graphAttemptKey{}).(int); ok {
		return a
	}
	return 1
}

// nonRetryable codes: the failure would repeat or was a decision.
var nonRetryable = map[schema.Code]bool{
	schema.CodeBudgetExhausted: true, schema.CodeCancelled: true,
	schema.CodePolicyDenied: true, schema.CodeInvalidInput: true,
	schema.CodeApprovalRequired: true,
}

// execNodeWithPolicy runs one node with its effective retry policy and
// per-attempt timeout (n must already be graph.Effective). A tool node's
// retry dispatches a fresh call, an agent node's spawns a fresh child run.
func (e *Engine) execNodeWithPolicy(ctx context.Context, scope, runID string, run store.RunRecord, g graph.Graph, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord, depth int) nodeOutcome {
	attempts := 1
	if n.Kind.Retryable() {
		attempts = n.Retry.Attempts()
	}
	timeout := n.TimeoutDuration()
	var oc nodeOutcome
	// design 22 F3: identical inputs reuse a cached output
	model := n.Model
	if model == "" {
		model = run.Definition.Model
	}
	cacheKey, cacheable := e.nodeCacheKey(n, model, state)
	if cacheable {
		if out, ok := e.nodeCache().Get(ctx, cacheKey); ok {
			e.appendToolEvent(scope, runID, run.TaskID, EventGraphNodeCached, map[string]any{"step_key": step.StepKey, "node": step.Node})
			return nodeOutcome{out: out}
		}
		defer func(oc *nodeOutcome) {
			if oc.err == nil && oc.park == "" && len(oc.out) > 0 {
				e.nodeCache().Put(context.Background(), cacheKey, oc.out, n.CacheTTL())
			}
		}(&oc)
	}
	for attempt := 1; ; attempt++ {
		actx, cancel := ctx, context.CancelFunc(func() {})
		if timeout > 0 {
			actx, cancel = context.WithTimeout(ctx, timeout)
		}
		actx = context.WithValue(actx, graphAttemptKey{}, attempt)
		oc = e.execNestedNode(actx, scope, runID, run, g, n, state, step, depth)
		timedOut := timeout > 0 && errors.Is(actx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
		cancel()
		if timedOut && oc.park != store.WaitApproval && oc.park != store.WaitInput && oc.park != store.WaitChild {
			if n.Kind == graph.KindAgent && step.ChildRunID != "" {
				_ = e.Cancel(WithScope(context.Background(), scope), step.ChildRunID)
			}
			oc = nodeOutcome{err: errInfo("timeout", "node "+step.Node+" timed out after "+timeout.String())}
		}
		if oc.err == nil || oc.park != "" || attempt >= attempts || nonRetryable[oc.err.Code] ||
			ctx.Err() != nil || e.ctx.Err() != nil {
			return oc
		}
		delay := n.Retry.Delay(attempt + 1)
		e.appendToolEvent(scope, runID, run.TaskID, EventGraphNodeRetry, map[string]any{
			"step_key": step.StepKey, "node": step.Node, "attempt": attempt + 1,
			"error": oc.err.Message, "delay_ms": delay.Milliseconds()})
		e.publishRunEvents(scope, runID)
		// the next attempt starts fresh: a new tool call / child run
		if step.CallID != "" || step.ChildRunID != "" {
			step.CallID, step.ChildRunID = "", ""
			if err := e.transact(context.Background(), func(tx store.Tx) error {
				return tx.Graph().UpdateStep(context.Background(), step)
			}); err != nil {
				return nodeOutcome{err: errInfo(schema.CodeInternal, err.Error())}
			}
		}
		select {
		case <-ctx.Done():
			return oc
		case <-e.ctx.Done():
			return oc
		case <-time.After(delay):
		}
	}
}

// errorValue is what an OnError route writes into its state key.
func errorValue(node string, err *store.ErrorInfo) json.RawMessage {
	b, _ := json.Marshal(map[string]string{"node": node, "code": string(err.Code), "message": err.Message})
	return b
}

// routeError applies a failed node's OnError route to state and returns
// the next node ("" = END).
func routeError(r *graph.ErrorRoute, node string, err *store.ErrorInfo, state map[string]json.RawMessage) string {
	if r.Key != "" {
		state[r.Key] = errorValue(node, err)
	}
	if r.To == graph.END {
		return ""
	}
	return r.To
}
