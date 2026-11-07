package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/graph/kernelgraph"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Workflow runs on the kernel (deep replacement D2): with
// Config.KernelWorkflows a graph run is a compiled kernelgraph workflow
// whose thread lives in the engine store. The workflow routes, folds state
// and counts visits; each root node is executed whole by the engine
// (execNodeWithPolicy: retry/timeout/cache, nested steps, tools with
// approvals, child agents) and the hooks keep the engine's records: the
// root step log and events (BeforeNode), and — committed with the node's
// kernel outcome through OnCommit — the step result + state snapshot, the
// graph checkpoint (RunView), usage and active time (AfterNode). A park
// (approval, child, input) is a kernel interrupt; a re-queued run resumes
// it and the node re-runs, finding its step resolved or resuming it.

type wfDriverKey struct{}

// wfDriver is one worker's run context, carried to the hooks and executor.
type wfDriver struct {
	e            *Engine
	scope, runID string
	activity     *time.Time
	outcomes     sync.Map // step key → nodeOutcome (usage/model for AfterNode)
}

// errWfStop ends the worker: the run was finalized or parked by a hook.
var errWfStop = errors.New("workflow run stopped")

func driverOf(ctx context.Context) *wfDriver { return ctx.Value(wfDriverKey{}).(*wfDriver) }

// workflowFor compiles (once per graph digest) the kernel workflow of g.
func (e *Engine) workflowFor(g graph.Graph) (*kernelgraph.Workflow, error) {
	key := g.Name + "@" + g.Digest()
	if wf, ok := e.workflows.Load(key); ok {
		return wf.(*kernelgraph.Workflow), nil
	}
	wf, err := kernelgraph.Compile(g, kernelgraph.Options{
		Funcs:        e.cfg.Funcs,
		Graphs:       func(name string) (graph.Graph, bool) { gg, err := e.graphByName(name); return gg, err == nil },
		Exec:         wfExec{},
		ExecAll:      true,
		Checkpointer: e.wfSaver,
		Hooks:        kernelgraph.Hooks{BeforeNode: wfBefore, AfterNode: wfAfter},
	})
	if err != nil {
		return nil, err
	}
	actual, _ := e.workflows.LoadOrStore(key, wf)
	return actual.(*kernelgraph.Workflow), nil
}

// kernelWorkflowWorker drives one claimed graph run.
func (e *Engine) kernelWorkflowWorker(ctx context.Context, scope, runID string) {
	activity := e.now()
	d := &wfDriver{e: e, scope: scope, runID: runID, activity: &activity}
	err := d.run(context.WithValue(ctx, wfDriverKey{}, d))
	e.publishRunEvents(scope, runID)
	if err == nil || errors.Is(err, errWfStop) || e.ctx.Err() != nil || ctx.Err() != nil {
		return
	}
	e.log.Error("graph workflow", "run", runID, "err", err)
	e.failRun(scope, runID, err)
}

func (d *wfDriver) run(ctx context.Context) error {
	e := d.e
	var run store.RunRecord
	var cp store.GraphCheckpointRecord
	var g graph.Graph
	live := false
	if err := e.transactRetry(ctx, func() { live = false }, func(tx store.Tx) error {
		var err error
		if run, err = tx.Runs().Get(ctx, d.scope, d.runID); err != nil {
			return err
		}
		if run.Status != store.RunRunning {
			return nil
		}
		if g, err = e.graphByName(run.Definition.Graph); err != nil {
			return err
		}
		cp, err = tx.Graph().GetCheckpoint(ctx, d.scope, d.runID)
		if schema.CodeOf(err) == schema.CodeNotFound {
			input, ierr := e.graphInputText(ctx, tx, d.scope, d.runID)
			if ierr != nil {
				return ierr
			}
			cp = store.GraphCheckpointRecord{Scope: d.scope, RunID: d.runID, Frontier: []string{g.Start},
				State: initialGraphState(g, input, run.Definition), Visits: map[string]int{}, UpdatedAt: e.now()}
			if err := tx.Graph().PutCheckpoint(ctx, &cp, 0); err != nil {
				return err
			}
			cp.Checkpoint = 1
		} else if err != nil {
			return err
		}
		live = true
		return nil
	}); err != nil || !live {
		return err
	}
	if run.CancelRequested {
		return d.finalize(ctx, store.RunCancelled, "", nil)
	}
	wf, err := e.workflowFor(g)
	if err != nil {
		return err
	}
	thread := d.scope + "/" + d.runID
	snap, err := wf.Runnable().GetState(ctx, kernel.Thread(thread))
	var res *kernelgraph.Result
	switch {
	case errors.Is(err, kernel.ErrNoThread):
		if len(cp.Frontier) == 0 {
			return d.finalize(ctx, store.RunSucceeded, graphResult(g, cp.State), nil)
		}
		res, err = wf.RunAt(ctx, thread, cp.State, cp.Frontier[0], cp.Visits)
	case err != nil:
		return err
	case len(snap.Interrupts) > 0:
		// re-queued after a park was resolved (decision, input, child):
		// the node re-runs and finds its step resolved or resumes it
		answers := map[string]json.RawMessage{}
		for _, it := range snap.Interrupts {
			answers[it.ID] = json.RawMessage(`null`)
		}
		res, err = wf.Resume(ctx, thread, answers)
	case len(snap.Next) > 0:
		res, err = wf.Continue(ctx, thread)
	default:
		res, err = wf.Continue(ctx, thread) // finished: read the final state
	}
	if err != nil {
		var ne *kernelgraph.NodeError
		switch {
		case errors.Is(err, errWfStop):
			return nil
		case errors.As(err, &ne):
			return d.finalize(ctx, store.RunFailed, "", &store.ErrorInfo{Code: schema.Code(ne.Code), Message: ne.Err.Error()})
		}
		return err
	}
	if res.Interrupted() {
		return nil // parked: Decide / ProvideInput / the child re-queue the run
	}
	return d.finalize(ctx, store.RunSucceeded, graphResult(g, res.State), nil)
}

func (d *wfDriver) finalize(ctx context.Context, status, result string, einfo *store.ErrorInfo) error {
	var fx finalizeEffects
	err := d.e.transactRetry(ctx, func() { fx = finalizeEffects{} }, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, d.scope, d.runID)
		if err != nil || store.TerminalRun(run.Status) {
			return err
		}
		since := *d.activity
		if run.Status == store.RunRunning {
			d.e.accActive(&run, &since)
		}
		if run.CancelRequested {
			status, result, einfo = store.RunCancelled, "", nil
		}
		return d.e.finalizeTx(ctx, tx, &run, status, result, einfo, &fx)
	})
	if err == nil {
		d.e.applyFinalizeEffects(&fx)
	}
	return err
}

// wfBefore checks cancel/budget and records the root step (graphBoundary).
func wfBefore(ctx context.Context, s kernelgraph.StepInfo, n graph.Node, _ map[string]json.RawMessage) error {
	d := driverOf(ctx)
	e := d.e
	var fx finalizeEffects
	stop := false
	err := e.transactRetry(ctx, func() { fx, stop = finalizeEffects{}, false }, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, d.scope, d.runID)
		if err != nil {
			return err
		}
		switch {
		case store.TerminalRun(run.Status) || run.Status != store.RunRunning:
			stop = true
			return nil
		case run.CancelRequested:
			stop = true
			return e.finalizeTx(ctx, tx, &run, store.RunCancelled, "", nil, &fx)
		}
		if msg := e.budgetExceeded(&run); msg != "" {
			stop = true
			return e.finalizeTx(ctx, tx, &run, store.RunFailed, "", &store.ErrorInfo{Code: schema.CodeBudgetExhausted, Message: msg}, &fx)
		}
		step, err := tx.Graph().GetStep(ctx, d.scope, d.runID, s.Key)
		switch {
		case schema.CodeOf(err) == schema.CodeNotFound:
			step = store.GraphStepRecord{Scope: d.scope, RunID: d.runID, StepKey: s.Key, Node: s.Node, Iteration: s.Iteration,
				Status: store.GraphStepRunning, StartedAt: e.now()}
			if err := tx.Graph().InsertStep(ctx, &step); err != nil {
				return err
			}
			e.graphEventTx(tx, run, schema.EventGraphNodeStarted, graphNodeData{Node: s.Node, StepKey: s.Key})
		case err != nil:
			return err
		case step.Status == store.GraphStepFailed:
			stop = true
			return e.finalizeTx(ctx, tx, &run, store.RunFailed, "", &store.ErrorInfo{Code: schema.CodeInternal, Message: "graph step failed: " + step.Error}, &fx)
		}
		return nil
	})
	if err != nil {
		return err
	}
	e.applyFinalizeEffects(&fx)
	if stop {
		return errWfStop
	}
	return nil
}

// wfExec executes a root node whole through the engine.
type wfExec struct{}

func (wfExec) Execute(ctx context.Context, g graph.Graph, node string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	d := driverOf(ctx)
	e := d.e
	si, _ := kernelgraph.Step(ctx)
	for {
		var step store.GraphStepRecord
		if err := e.readTx(ctx, func(tx store.Tx) (err error) {
			step, err = tx.Graph().GetStep(ctx, d.scope, d.runID, si.Key)
			return err
		}); err != nil {
			return nil, err
		}
		switch step.Status {
		case store.GraphStepSucceeded:
			return step.Output, nil // resolved outside the worker (ProvideInput)
		case store.GraphStepWaiting:
			if _, err := kernel.Interrupt(ctx, map[string]string{"park": store.WaitInput, "step": si.Key}); err != nil {
				return nil, err
			}
			continue
		}
		run, err := e.graphRunRecord(ctx, d.scope, d.runID)
		if err != nil {
			return nil, err
		}
		oc := e.execNodeWithPolicy(ctx, d.scope, d.runID, run, g, g.Effective(node, n), st, &step, 0)
		if oc.park != "" {
			if _, err := kernel.Interrupt(ctx, map[string]string{"park": oc.park, "step": si.Key}); err != nil {
				return nil, err
			}
			continue
		}
		if oc.err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err() // cancelled / closing: leave the step running
			}
			return nil, &kernelgraph.NodeError{Node: node, Code: string(oc.err.Code), Err: errors.New(oc.err.Message)}
		}
		d.outcomes.Store(si.Key, oc)
		if len(oc.out) == 0 {
			return step.Output, nil
		}
		return oc.out, nil
	}
}

// wfAfter registers the root commit (graphCommit) with the node's outcome.
func wfAfter(ctx context.Context, s kernelgraph.StepInfo, n graph.Node, out json.RawMessage, st map[string]json.RawMessage, nodeErr error, next string) error {
	d := driverOf(ctx)
	e := d.e
	var oc nodeOutcome
	if v, ok := d.outcomes.LoadAndDelete(s.Key); ok {
		oc = v.(nodeOutcome)
	}
	state := copyState(st)
	kernel.OnCommit(ctx, func(ctx context.Context, tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, d.scope, d.runID)
		if err != nil {
			return err
		}
		if run.Status != store.RunRunning {
			return errWfStop
		}
		since := *d.activity
		e.accActive(&run, &since)
		step, err := tx.Graph().GetStep(ctx, d.scope, d.runID, s.Key)
		if err != nil {
			return err
		}
		fin := e.now()
		step.FinishedAt = &fin
		if nodeErr != nil {
			msg := nodeErr.Error()
			var ne *kernelgraph.NodeError
			if errors.As(nodeErr, &ne) && ne.Err != nil {
				msg = ne.Err.Error()
			}
			step.Status, step.Error = store.GraphStepFailed, msg
			if err := tx.Graph().UpdateStep(ctx, &step); err != nil {
				return err
			}
			e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{Node: s.Node, StepKey: s.Key, Status: store.GraphStepFailed, Error: msg})
		} else {
			step.Status, step.Output, step.Error = store.GraphStepSucceeded, out, ""
			step.State = graphStateSnapshot(state)
			if err := tx.Graph().UpdateStep(ctx, &step); err != nil {
				return err
			}
			if u := oc.usage; u != nil {
				run.Usage.InputTokens += u.InputTokens
				run.Usage.OutputTokens += u.OutputTokens
				run.Usage.CacheReadTokens += u.CacheReadTokens
				run.Usage.CacheWriteTokens += u.CacheWriteTokens
				run.Usage.ReasoningTokens += u.ReasoningTokens
				run.Usage.Known = run.Usage.Known && u.Known
				if err := tx.Manifests().Insert(ctx, &store.ManifestRecord{Scope: d.scope, RunID: d.runID, Turn: int(-step.Seq), Kind: "graph",
					Model: oc.model, EstTokens: u.InputTokens + u.OutputTokens, ActualInputTokens: u.InputTokens,
					StrategyVersion: compactStrategyVersion, CreatedAt: e.now()}); err != nil {
					return err
				}
			}
			e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{Node: s.Node, StepKey: s.Key, Status: store.GraphStepSucceeded})
		}
		cp, err := tx.Graph().GetCheckpoint(ctx, d.scope, d.runID)
		if err != nil {
			return err
		}
		cp.State, cp.Frontier = state, []string{}
		if next != "" && !(nodeErr != nil && n.OnError == nil) {
			cp.Frontier = []string{next}
		}
		if cp.Visits == nil {
			cp.Visits = map[string]int{}
		}
		cp.Visits[s.Node] = s.Iteration
		cp.UpdatedAt = e.now()
		if err := tx.Graph().PutCheckpoint(ctx, &cp, cp.Checkpoint); err != nil {
			return err
		}
		run.UpdatedAt = e.now()
		if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
			return err
		}
		*d.activity = since
		return nil
	})
	return nil
}

var _ kernelgraph.Executor = wfExec{}

// wfState is the engine's workflow-driver state (Config.KernelWorkflows).
type wfState struct {
	workflows sync.Map // graph name@digest → *kernelgraph.Workflow
	wfSaver   *storesaver.Saver
}

func (e *Engine) initWorkflows() {
	// run claims and OwnerEpoch fencing already serialize a run's thread
	e.wfSaver = storesaver.New(e.store, "kernel-workflows", storesaver.WithoutLeases())
}
