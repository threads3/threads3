package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/threads3/framework/kernel"
)

// The workflow (graph run) loop as a kernel graph (P4, step 1), the twin
// of kernelloop.go: nodes are graphWorker's own steps.
//
//	START → boundary ─exec──→ exec ─┬→ commit → boundary
//	                 │              └park→ END
//	                 ├commit→ commit (step resolved outside the worker)
//	                 └done/park→ END
//
// The node's action and outcome stay in process (graphVars, carried by
// the context like the worker's activity clock): durability is the
// domain tables' (checkpoint row, step log), the kernel thread is
// in-memory and lives as long as the worker.

var graphNext = kernel.NewChannel[string]("graph_next")

// graphVars is one worker's in-flight action/outcome.
type graphVars struct {
	act      *graphAction
	outcome  nodeOutcome
	activity *time.Time
}

type graphVarsKey struct{}

func (e *Engine) buildGraphLoop() (*kernel.Runnable, error) {
	vars := func(ctx context.Context) *graphVars { return ctx.Value(graphVarsKey{}).(*graphVars) }
	ids := func(s kernel.State) (string, string) { return loopScope.Get(s), loopRun.Get(s) }
	g := kernel.New(loopScope, loopRun, graphNext).
		AddNode("boundary", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			v := vars(ctx)
			e.graphSteps.Add(1)
			act, err := e.graphBoundary(ctx, scope, runID, v.activity)
			if err != nil {
				return nil, err
			}
			v.act, v.outcome = act, nodeOutcome{}
			switch {
			case act == nil || act.park != "":
				e.publishRunEvents(scope, runID)
				return kernel.Update(graphNext.Set(kernel.END)), nil
			case act.commit:
				// resolved outside the worker (ProvideInput): commit its
				// recorded output, don't re-execute
				v.outcome = nodeOutcome{out: act.step.Output}
				return kernel.Update(graphNext.Set("commit")), nil
			}
			return kernel.Update(graphNext.Set("exec")), nil
		}).
		AddNode("exec", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			v := vars(ctx)
			v.outcome = e.execGraphNode(ctx, scope, runID, v.act)
			if v.outcome.park != "" {
				e.publishRunEvents(scope, runID)
				return kernel.Update(graphNext.Set(kernel.END)), nil // Decide/ProvideInput re-queues
			}
			return kernel.Update(graphNext.Set("commit")), nil
		}).
		AddNode("commit", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			scope, runID := ids(s)
			v := vars(ctx)
			if err := e.graphCommit(ctx, scope, runID, v.act, v.outcome, v.activity); err != nil {
				return nil, err
			}
			e.publishRunEvents(scope, runID)
			return nil, nil
		}).
		AddEdge(kernel.START, "boundary").
		AddConditionalEdges("boundary", func(s kernel.State) string { return graphNext.Get(s) }, "exec", "commit", kernel.END).
		AddConditionalEdges("exec", func(s kernel.State) string { return graphNext.Get(s) }, "commit", kernel.END).
		AddEdge("commit", "boundary")
	return g.Compile(kernel.WithRecursionLimit(1<<30), kernel.WithCheckpointer(e.loopSaver))
}

// kernelGraphWorker is graphWorker driven by the kernel graph.
func (e *Engine) kernelGraphWorker(ctx context.Context, scope, runID string) {
	activity := e.now()
	ctx = context.WithValue(ctx, graphVarsKey{}, &graphVars{activity: &activity})
	thread := "graph:" + runID
	defer e.loopSaver.DeleteThread(context.WithoutCancel(ctx), thread)
	_, err := e.graphLoop.Invoke(ctx, kernel.Thread(thread), kernel.Values(loopScope.Set(scope), loopRun.Set(runID)))
	if err == nil || e.ctx.Err() != nil || ctx.Err() != nil {
		return
	}
	var ne *kernel.NodeError
	step := "graph kernel"
	if errors.As(err, &ne) {
		step, err = "graph "+ne.Node, ne.Err
	}
	e.log.Error(step, "run", runID, "err", err)
	e.failRun(scope, runID, err)
}
