package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/threads3/framework/i18n"
	"sync"
	"time"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/graph/kernelgraph"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Workflow runs on the kernel: a graph run is a compiled kernelgraph workflow
// whose thread lives in the engine store. The workflow routes, folds state
// and counts visits, and runs parallel branches, subgraphs and map items
// as nested kernel threads; every other node — at the root or nested — is
// executed by the engine (execNodeWithPolicy: retry/timeout/cache, tools
// with approvals, child agents, interrupts). The hooks keep the engine's
// records: the step log and events (BeforeNode), and — committed with the
// node's kernel outcome through OnCommit — the step result, usage and, for
// root steps, the state snapshot, the graph checkpoint (RunView) and active
// time (AfterNode). A park (approval, child, input) is a kernel interrupt
// (nested ones surface on their composite node); a re-queued run resumes
// them and the node re-runs, finding its step resolved or resuming it.

type wfDriverKey struct{}

// wfDriver is one worker's run context, carried to the hooks and executor.
type wfDriver struct {
	e            *Engine
	scope, runID string
	activity     *time.Time
	outcomes     sync.Map // step key → nodeOutcome (usage/model for AfterNode)
	// stepMu serializes the run's step inserts (parallel branches allocate
	// step seqs concurrently; seqs are per run)
	stepMu sync.Mutex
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
		ExecLeaves:   true,
		Checkpointer: e.wfSaver,
		Hooks:        kernelgraph.Hooks{BeforeNode: wfBefore, AfterNode: wfAfter},
	})
	if err != nil {
		return nil, err
	}
	actual, _ := e.workflows.LoadOrStore(key, wf)
	return actual.(*kernelgraph.Workflow), nil
}

// graphWorker drives one claimed graph run (a Definition naming a graph);
// graph runs share the engine's events, approvals, budgets, cancellation
// and crash recovery with agent turns.
func (e *Engine) graphWorker(ctx context.Context, scope, runID string) {
	activity := e.now()
	d := &wfDriver{e: e, scope: scope, runID: runID, activity: &activity}
	err := d.run(context.WithValue(ctx, wfDriverKey{}, d))
	e.publishRunEvents(scope, runID)
	// a run finalized from inside the workflow (a hook) may have had
	// kernel writes after finalizeTx dropped its threads: drop them again
	if run, rerr := e.readRun(context.WithoutCancel(ctx), scope, runID); rerr == nil && store.TerminalRun(run.Status) {
		e.logTx("drop workflow threads", runID, e.transact(context.WithoutCancel(ctx), func(tx store.Tx) error {
			return tx.Kernel().DeleteThreadTree(context.WithoutCancel(ctx), wfSaverScope, scope+"/"+runID)
		}))
	}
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
		res, err = wf.Resume(ctx, thread, kernelgraph.Answer(&kernelgraph.Result{Interrupts: snap.Interrupts}, json.RawMessage(`null`)))
	case len(snap.Next) > 0:
		res, err = wf.Continue(ctx, thread)
	default:
		res, err = wf.Continue(ctx, thread) // finished: read the final state
	}
	for {
		if err != nil {
			var ne *kernelgraph.NodeError
			switch {
			case errors.Is(err, errWfStop):
				return nil
			case errors.As(err, &ne):
				return d.finalize(ctx, store.RunFailed, "", &store.ErrorInfo{Code: schema.Code(ne.Code), Message: wfErrMessage(ne)})
			}
			return err
		}
		if !res.Interrupted() {
			return d.finalize(ctx, store.RunSucceeded, graphResult(g, res.State), nil)
		}
		// A composite node surfaces its children's pauses one at a time: a
		// later child may already be resolved (its decision came with an
		// earlier one's) while the run is still running — answer it now.
		// A run that parked (waiting) is re-queued by Decide /
		// ProvideInput / the child.
		cur, rerr := e.readRun(ctx, d.scope, d.runID)
		if rerr != nil {
			return rerr
		}
		if cur.Status != store.RunRunning || cur.CancelRequested {
			return nil
		}
		res, err = wf.Resume(ctx, thread, kernelgraph.Answer(res, json.RawMessage(`null`)))
	}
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
func wfBefore(ctx context.Context, s kernelgraph.StepInfo, n graph.Node, st map[string]json.RawMessage) error {
	d := driverOf(ctx)
	e := d.e
	var fx finalizeEffects
	stop := false
	// parallel branches insert steps concurrently: serialize the step seq
	d.stepMu.Lock()
	defer d.stepMu.Unlock()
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
				Branch: s.Branch, Status: store.GraphStepRunning, StartedAt: e.now(), Input: subgraphInput(n, st)}
			if err := tx.Graph().InsertStep(ctx, &step); err != nil {
				return err
			}
			if err := e.graphEventTx(tx, run, schema.EventGraphNodeStarted, graphNodeData{Node: s.Node, StepKey: s.Key, Branch: s.Branch}); err != nil {
				return err
			}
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
		run, err := e.readRun(ctx, d.scope, d.runID)
		if err != nil {
			return nil, err
		}
		oc := e.execNodeWithPolicy(ctx, d.scope, d.runID, run, g.Effective(node, n), st, &step)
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

// wfAfter registers the step commit (root: state, checkpoint, active time) with the node's outcome.
func wfAfter(ctx context.Context, s kernelgraph.StepInfo, n graph.Node, out json.RawMessage, st map[string]json.RawMessage, nodeErr error, next string) error {
	d := driverOf(ctx)
	e := d.e
	var oc nodeOutcome
	if v, ok := d.outcomes.LoadAndDelete(s.Key); ok {
		oc = v.(nodeOutcome)
	}
	state := copyState(st)
	if s.Branch != "" {
		kernel.OnCommit(ctx, func(ctx context.Context, tx store.Tx) error { return e.nestedStepTx(ctx, tx, d, s, out, nodeErr, oc) })
		return nil
	}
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
			msg := wfErrMessage(nodeErr)
			step.Status, step.Error = store.GraphStepFailed, msg
			if err := tx.Graph().UpdateStep(ctx, &step); err != nil {
				return err
			}
			if err := e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{Node: s.Node, StepKey: s.Key, Status: store.GraphStepFailed, Error: msg}); err != nil {
				return err
			}
		} else {
			step.Status, step.Output, step.Error = store.GraphStepSucceeded, out, ""
			step.State = graphStateSnapshot(state)
			if err := tx.Graph().UpdateStep(ctx, &step); err != nil {
				return err
			}
			if err := e.graphUsageTx(ctx, tx, &run, step.Seq, oc); err != nil {
				return err
			}
			if err := e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{Node: s.Node, StepKey: s.Key, Status: store.GraphStepSucceeded}); err != nil {
				return err
			}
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

// nestedStepTx records a nested step's outcome (the root step and the
// graph checkpoint are the composite node's, committed when it ends).
func (e *Engine) nestedStepTx(ctx context.Context, tx store.Tx, d *wfDriver, s kernelgraph.StepInfo, out json.RawMessage, nodeErr error, oc nodeOutcome) error {
	run, err := tx.Runs().Get(ctx, d.scope, d.runID)
	if err != nil {
		return err
	}
	// a sibling branch may have parked the run (waiting) while this step
	// ran: the run is alive and the finished step still commits, or the
	// resume would run it again
	if run.Status != store.RunRunning && run.Status != store.RunWaiting {
		return errWfStop
	}
	step, err := tx.Graph().GetStep(ctx, d.scope, d.runID, s.Key)
	if err != nil {
		return err
	}
	fin := e.now()
	step.FinishedAt = &fin
	ev := graphNodeData{Node: s.Node, StepKey: s.Key, Branch: s.Branch, Status: store.GraphStepSucceeded}
	if nodeErr != nil {
		step.Status, step.Error = store.GraphStepFailed, wfErrMessage(nodeErr)
		ev.Status, ev.Error = store.GraphStepFailed, step.Error
	} else {
		step.Status, step.Output, step.Error = store.GraphStepSucceeded, out, ""
	}
	if err := tx.Graph().UpdateStep(ctx, &step); err != nil {
		return err
	}
	// the event append serializes on the run row: re-read it before the
	// usage update so concurrent branches do not lose a version race
	if err := e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, ev); err != nil {
		return err
	}
	if oc.usage == nil {
		return nil
	}
	if run, err = tx.Runs().Get(ctx, d.scope, d.runID); err != nil {
		return err
	}
	if err := e.graphUsageTx(ctx, tx, &run, step.Seq, oc); err != nil {
		return err
	}
	run.UpdatedAt = e.now()
	return tx.Runs().Update(ctx, &run, run.Version)
}

// graphUsageTx folds a node's model usage into the run and records its
// manifest (kind graph).
func (e *Engine) graphUsageTx(ctx context.Context, tx store.Tx, run *store.RunRecord, stepSeq int64, oc nodeOutcome) error {
	u := oc.usage
	if u == nil {
		return nil
	}
	run.Usage.Add(u)
	return tx.Manifests().Insert(ctx, &store.ManifestRecord{Scope: run.Scope, RunID: run.ID, Turn: int(-stepSeq), Kind: "graph",
		Model: oc.model, EstTokens: u.InputTokens + u.OutputTokens, ActualInputTokens: u.InputTokens,
		StrategyVersion: compactStrategyVersion, CreatedAt: e.now()})
}

// subgraphInput is the child state a subgraph step starts from (recorded
// on its step for observability), nil for other kinds.
func subgraphInput(n graph.Node, st map[string]json.RawMessage) json.RawMessage {
	if n.Kind != graph.KindSubgraph {
		return nil
	}
	child := map[string]json.RawMessage{}
	for pk, ck := range n.InMap {
		if v, ok := graph.Get(st, pk); ok {
			child[ck] = v
		}
	}
	b, _ := json.Marshal(child)
	return b
}

// wfErrMessage is the engine's wording of a node failure.
func wfErrMessage(err error) string {
	var me *kernelgraph.MapError
	if errors.As(err, &me) {
		switch me.Kind {
		case kernelgraph.MapMissing:
			return i18n.Sprintf("map: variable %q has no value", me.Items)
		case kernelgraph.MapNotArray:
			return i18n.Sprintf("map: variable %q is not an array", me.Items)
		case kernelgraph.MapTooMany:
			return i18n.Sprintf("map: %d items, more than the limit of %d", me.Count, me.Limit)
		case kernelgraph.MapItem:
			return i18n.Sprintf("map item %d failed: %s", me.Index+1, me.Message)
		}
	}
	var ne *kernelgraph.NodeError
	if errors.As(err, &ne) && ne.Err != nil {
		return ne.Err.Error()
	}
	return err.Error()
}

var _ kernelgraph.Executor = wfExec{}

// wfSaverScope holds the workflow threads (deleted when a run finalizes).
const wfSaverScope = "kernel-workflows"

// wfState is the engine's workflow-driver state.
type wfState struct {
	workflows sync.Map // graph name@digest → *kernelgraph.Workflow
	wfSaver   checkpoint.Saver
}

func (e *Engine) initWorkflows() {
	// run claims and OwnerEpoch fencing already serialize a run's thread
	e.wfSaver = e.saver(wfSaverScope)
}
