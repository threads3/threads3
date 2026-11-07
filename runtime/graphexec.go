package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// graphWorker drives a run whose Definition names a graph: the boundary
// transaction picks the frontier head and records the step, the node
// executes outside the transaction, and the commit transaction folds
// the output into state, advances the frontier and CAS-writes the
// checkpoint. Graph runs share the engine's events, approvals, budgets,
// cancellation and crash recovery with agent turns.
func (e *Engine) graphWorker(ctx context.Context, scope, runID string) {
	if e.cfg.KernelWorkflows {
		e.kernelWorkflowWorker(ctx, scope, runID)
		return
	}
	if e.graphLoop != nil {
		e.kernelGraphWorker(ctx, scope, runID)
		return
	}
	activity := e.now()
	for {
		act, err := e.graphBoundary(ctx, scope, runID, &activity)
		if err != nil {
			if e.ctx.Err() != nil || ctx.Err() != nil {
				return // engine closing / run cancelled
			}
			e.log.Error("graph boundary", "run", runID, "err", err)
			e.failRun(scope, runID, err)
			return
		}
		if act == nil || act.park != "" {
			e.publishRunEvents(scope, runID)
			return // finalized or parked in waiting
		}
		var outcome nodeOutcome
		if act.commit {
			// Step already resolved outside the worker (ProvideInput):
			// commit its recorded output, don't re-execute.
			outcome = nodeOutcome{out: act.step.Output}
		} else {
			outcome = e.execGraphNode(ctx, scope, runID, act)
		}
		if outcome.park != "" {
			e.publishRunEvents(scope, runID)
			return // parked; Decide/ProvideInput re-queues the run
		}
		if err := e.graphCommit(ctx, scope, runID, act, outcome, &activity); err != nil {
			if e.ctx.Err() != nil || ctx.Err() != nil {
				return
			}
			e.log.Error("graph commit", "run", runID, "err", err)
			e.failRun(scope, runID, err)
			return
		}
		e.publishRunEvents(scope, runID)
	}
}

// transactRetry re-runs a retry-safe worker transaction when a version
// CAS loses to a concurrent run mutation (Cancel/Decide/ProvideInput or
// a sibling branch). Same pattern as Engine.Cancel: up to 5 attempts,
// the callback rolled back cleanly each time. `reset` clears the
// closure outputs before each attempt.
func (e *Engine) transactRetry(ctx context.Context, reset func(), fn func(tx store.Tx) error) error {
	var err error
	for i := 0; i < 5; i++ {
		reset()
		err = e.transact(ctx, fn)
		if schema.CodeOf(err) != schema.CodeStateConflict {
			return err
		}
	}
	return err
}

// graphAction is the boundary's verdict: execute (or resume) one node.
type graphAction struct {
	park   string // wait reason when the boundary itself parks
	g      graph.Graph
	run    store.RunRecord
	name   string
	node   graph.Node
	step   store.GraphStepRecord
	cp     store.GraphCheckpointRecord
	commit bool // step already resolved (interrupt input): commit only
}

// graphBoundary decides the next action for a graph run inside one
// transaction: initialize the checkpoint, pop the frontier head, check
// cancel/budget/visits, record or resume the step.
func (e *Engine) graphBoundary(ctx context.Context, scope, runID string, activity *time.Time) (*graphAction, error) {
	var act *graphAction
	var fx finalizeEffects
	since := *activity
	err := e.transactRetry(ctx, func() {
		act = nil
		fx = finalizeEffects{}
	}, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		if store.TerminalRun(run.Status) {
			return nil
		}
		if run.CancelRequested && (run.Status == store.RunQueued || run.Status == store.RunRunning) {
			return e.finalizeTx(ctx, tx, &run, store.RunCancelled, "", nil, &fx)
		}
		if run.Status != store.RunRunning {
			return nil // queued elsewhere or waiting
		}
		// Fold the held time on a per-attempt copy: transactRetry may run this
		// closure again and the caller's marker only moves once a transaction
		// that persists the run has committed.
		since = *activity
		e.accActive(&run, &since)

		g, err := e.graphByName(run.Definition.Graph)
		if err != nil {
			return err
		}
		act = &graphAction{g: g, run: run}

		cp, err := tx.Graph().GetCheckpoint(ctx, scope, runID)
		if err != nil {
			if schema.CodeOf(err) != schema.CodeNotFound {
				return err
			}
			// First execution: seed state with the run's input text.
			input, err := e.graphInputText(ctx, tx, scope, runID)
			if err != nil {
				return err
			}
			cp = store.GraphCheckpointRecord{
				Scope: scope, RunID: runID,
				Frontier:  []string{g.Start},
				State:     initialGraphState(g, input, run.Definition),
				Visits:    map[string]int{},
				UpdatedAt: e.now(),
			}
			if err := tx.Graph().PutCheckpoint(ctx, &cp, 0); err != nil {
				return err
			}
			// Stored version is expected+1; keep the in-memory record in
			// sync so the commit CAS uses the right expectation.
			cp.Checkpoint = 1
		}
		if cp.State == nil {
			cp.State = map[string]json.RawMessage{}
		}
		if cp.Visits == nil {
			cp.Visits = map[string]int{}
		}
		act.cp = cp

		if len(cp.Frontier) == 0 {
			return e.finalizeTx(ctx, tx, &run, store.RunSucceeded,
				graphResult(g, cp.State), nil, &fx)
		}
		name := cp.Frontier[0]
		n, ok := g.Nodes[name]
		if !ok {
			return e.finalizeTx(ctx, tx, &run, store.RunFailed, "",
				&store.ErrorInfo{Code: schema.CodeInternal,
					Message: "graph frontier references unknown node " + name}, &fx)
		}
		act.name, act.node = name, n

		if msg := e.budgetExceeded(&run); msg != "" {
			return e.finalizeTx(ctx, tx, &run, store.RunFailed, "",
				&store.ErrorInfo{Code: schema.CodeBudgetExhausted, Message: msg}, &fx)
		}
		if run.CancelRequested {
			return e.finalizeTx(ctx, tx, &run, store.RunCancelled, "", nil, &fx)
		}

		iter := cp.Visits[name] + 1
		if max := nodeMaxVisits(n); iter > max {
			return e.finalizeTx(ctx, tx, &run, store.RunFailed, "",
				&store.ErrorInfo{Code: schema.CodeBudgetExhausted,
					Message: fmt.Sprintf("node %s exceeded max visits", name)}, &fx)
		}
		stepKey := name + "#" + iterStr(iter)
		step, err := tx.Graph().GetStep(ctx, scope, runID, stepKey)
		switch {
		case schema.CodeOf(err) == schema.CodeNotFound:
			step = store.GraphStepRecord{
				Scope: scope, RunID: runID, StepKey: stepKey,
				Node: name, Iteration: iter,
				Status:    store.GraphStepRunning,
				StartedAt: e.now(),
			}
			if err := tx.Graph().InsertStep(ctx, &step); err != nil {
				return err
			}
			e.graphEventTx(tx, run, schema.EventGraphNodeStarted, graphNodeData{
				Node: name, StepKey: stepKey})
		case err != nil:
			return err
		case step.Status == store.GraphStepSucceeded:
			// Resolved outside the worker (ProvideInput); commit only.
			act.step, act.commit = step, true
			return nil
		case step.Status == store.GraphStepFailed:
			return e.finalizeTx(ctx, tx, &run, store.RunFailed, "",
				&store.ErrorInfo{Code: schema.CodeInternal,
					Message: "graph step failed: " + step.Error}, &fx)
		case step.Status == store.GraphStepWaiting:
			// Interrupt node parked; keep waiting (recoverability: a
			// waiting step never re-executes).
			if run.Status != store.RunWaiting {
				e.setStatusTx(tx, &run, store.RunWaiting, store.WaitInput,
					"graph interrupt")
				run.UpdatedAt = e.now()
				if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
					return err
				}
			}
			act.park = store.WaitInput
			return nil
		}
		act.step = step
		return nil
	})
	if err == nil {
		e.applyFinalizeEffects(&fx)
		// This transaction wrote the run (finalize or park) only when no node
		// is to be executed; otherwise graphCommit folds the time with the
		// node's own.
		if act == nil || act.park != "" || (act.step.StepKey == "" && !act.commit) {
			*activity = since
		}
	}
	if act != nil && act.step.StepKey == "" && act.park == "" {
		return nil, err // finalized or parked without an action
	}
	return act, err
}

// graphInputText renders the run's first user input as the `input`
// state value (JSON string).
func (e *Engine) graphInputText(ctx context.Context, tx store.Tx, scope, runID string) (json.RawMessage, error) {
	msgs, err := e.msgs(tx).List(ctx, scope, runID)
	if err != nil {
		return nil, err
	}
	var b strings.Builder
	for _, m := range msgs {
		if m.Message.Role != schema.RoleUser {
			continue
		}
		for _, blk := range m.Message.Content {
			if blk.Type != schema.BlockText {
				continue
			}
			// Engine-injected context is not user input.
			if strings.HasPrefix(blk.Text, "<project_instructions") ||
				strings.HasPrefix(blk.Text, "<memories>") {
				continue
			}
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(blk.Text)
		}
		break // only the first user message seeds `input`
	}
	return json.Marshal(b.String())
}

// graphResult renders state[Output]: strings verbatim, other values as JSON.
func graphResult(g graph.Graph, state map[string]json.RawMessage) string {
	v, ok := state[g.Output]
	if !ok {
		return ""
	}
	var s string
	if json.Unmarshal(v, &s) == nil {
		return s
	}
	return string(v)
}

func nodeMaxVisits(n graph.Node) int {
	if n.MaxVisits <= 0 {
		return 1
	}
	return n.MaxVisits
}

// graphRegistry resolves names a graph may reference.
func (e *Engine) graphRegistry() graph.Registry {
	tools := map[string]bool{}
	for _, d := range e.tools.Defs() {
		tools[d.Name] = true
	}
	agents := map[string]bool{"general": true}
	for n := range e.cfg.SubAgents {
		agents[n] = true
	}
	graphs := map[string]graph.Graph{}
	for k, g := range e.cfg.Graphs {
		graphs[k] = g
		graphs[g.Name] = g
	}
	models := map[string]bool{}
	for _, name := range e.ModelNames() {
		models[name] = true
	}
	return graph.Registry{Graphs: graphs, Funcs: e.cfg.Funcs,
		Agents: agents, Tools: tools, Models: models}
}

// HasGraph reports whether a workflow graph is registered under name.
func (e *Engine) HasGraph(name string) bool {
	_, err := e.graphByName(name)
	return err == nil
}

func (e *Engine) graphByName(name string) (graph.Graph, error) {
	if g, ok := e.cfg.Graphs[name]; ok {
		return g, nil
	}
	for _, g := range e.cfg.Graphs {
		if g.Name == name {
			return g, nil
		}
	}
	if e.cfg.GraphSource != nil {
		if g, ok := e.cfg.GraphSource(name); ok {
			return g, nil
		}
	}
	return graph.Graph{}, schema.Errorf(schema.CodeInvalidInput,
		"unknown graph %q", name)
}

// ValidateGraph statically validates g against the engine's registered
// tools, compute functions and configured graphs. extraAgents are
// additional agent names agent nodes may reference (e.g. published
// platform agents). Parallel/subgraph targets must already be known to
// the engine; use ValidateGraphSet for graphs that bring their own.
func (e *Engine) ValidateGraph(g graph.Graph, extraAgents []string) error {
	return e.ValidateGraphSet(g, nil, extraAgents)
}

// ValidateGraphSet is ValidateGraph with sibling graphs (parallel
// branches, subgraphs) supplied by name.
func (e *Engine) ValidateGraphSet(g graph.Graph, siblings map[string]graph.Graph, extraAgents []string) error {
	reg := e.graphRegistry()
	for _, a := range extraAgents {
		reg.Agents[a] = true
	}
	for name, sg := range siblings {
		reg.Graphs[name] = sg
		reg.Graphs[sg.Name] = sg
	}
	return graph.Validate(g, reg)
}

// nodeOutcome is what execGraphNode produces outside transactions.
type nodeOutcome struct {
	out  json.RawMessage
	park string // wait reason: parked, not committed
	err  *store.ErrorInfo
	// usage and model fill the manifest for model nodes.
	usage *schema.Usage
	model string
}

// execGraphNode executes (or resumes) one frontier node outside any
// transaction. Nested control nodes replay their branch progress from
// the durable step log.
func (e *Engine) execGraphNode(ctx context.Context, scope, runID string, act *graphAction) nodeOutcome {
	// The root path delegates to the same implementations nested nodes
	// use; the only difference is the checkpoint maintained by
	// graphBoundary/graphCommit.
	return e.execNodeWithPolicy(ctx, scope, runID, act.run, act.g, act.g.Effective(act.name, act.node),
		act.cp.State, &act.step, 0)
}

func copyState(in map[string]json.RawMessage) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func errInfo(code schema.Code, msg string) *store.ErrorInfo {
	return &store.ErrorInfo{Code: code, Message: msg}
}

// --- commit -----------------------------------------------------------------

// graphCommit folds a node's output into state (per its Out reducer or
// the parallel/subgraph key map), evaluates edges, advances the
// frontier, bumps visits and CAS-writes the checkpoint.
func (e *Engine) graphCommit(ctx context.Context, scope, runID string, act *graphAction, oc nodeOutcome, activity *time.Time) error {
	var fx finalizeEffects
	since := *activity
	err := e.transactRetry(ctx, func() {
		fx = finalizeEffects{}
	}, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		// per-attempt copy of the marker: a retried attempt starts from the
		// caller's value again, so no time is lost or counted twice
		since = *activity
		if run.Status == store.RunRunning {
			e.accActive(&run, &since)
		}
		if run.CancelRequested && !store.TerminalRun(run.Status) {
			return e.finalizeTx(ctx, tx, &run, store.RunCancelled, "", nil, &fx)
		}
		if run.Status != store.RunRunning {
			return nil // parked concurrently; replay resumes later
		}
		g := act.g
		cp := act.cp

		step := act.step
		fin := e.now()
		routed, next := false, ""
		if oc.err != nil {
			step.Status = store.GraphStepFailed
			step.Error = oc.err.Message
			step.FinishedAt = &fin
			if err := tx.Graph().UpdateStep(ctx, &step); err != nil {
				return err
			}
			e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{
				Node: act.name, StepKey: step.StepKey,
				Status: store.GraphStepFailed, Error: oc.err.Message})
			r := g.Effective(act.name, act.node).OnError
			if r == nil {
				return e.finalizeTx(ctx, tx, &run, store.RunFailed, "", oc.err, &fx)
			}
			// design 22 F1: the failure continues along the error route
			routed, next = true, routeError(r, act.name, oc.err, cp.State)
		}
		if !routed {
			if err := e.commitNodeOutput(ctx, tx, &run, act, &step, oc, &fin); err != nil {
				var fe foldError
				if errors.As(err, &fe) {
					return e.finalizeTx(ctx, tx, &run, store.RunFailed, "",
						errInfo(schema.CodeInternal, fe.Error()), &fx)
				}
				return err
			}
			next = nextNode(g, act.node, cp.State)
		}
		cp.Frontier = []string{}
		if next != "" {
			cp.Frontier = []string{next}
		}
		cp.Visits[act.name]++
		cp.UpdatedAt = e.now()
		if err := tx.Graph().PutCheckpoint(ctx, &cp, cp.Checkpoint); err != nil {
			return err
		}
		if !routed {
			e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{
				Node: act.name, StepKey: step.StepKey,
				Status: store.GraphStepSucceeded})
		}
		run.UpdatedAt = e.now()
		if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
			return err
		}
		if len(cp.Frontier) == 0 {
			return e.finalizeTx(ctx, tx, &run, store.RunSucceeded,
				graphResult(g, cp.State), nil, &fx)
		}
		return nil
	})
	if err == nil {
		e.applyFinalizeEffects(&fx)
		*activity = since
	}
	return err
}

// commitNodeOutput folds a succeeded node's output into the checkpoint
// state, completes its step (with the state snapshot) and folds model
// usage into the run.
func (e *Engine) commitNodeOutput(ctx context.Context, tx store.Tx, run *store.RunRecord, act *graphAction, step *store.GraphStepRecord, oc nodeOutcome, fin *time.Time) error {
	scope, runID, g, cp := run.Scope, run.ID, act.g, act.cp
	{
		out := oc.out
		if len(out) == 0 {
			out = step.Output // resolved externally (ProvideInput)
		}
		if err := foldNodeOutput(g, act.node, cp.State, out); err != nil {
			return foldError{err}
		}
		step.Status = store.GraphStepSucceeded
		step.Output = out
		step.Error = ""
		step.FinishedAt = fin
		// Per-step state snapshot for time-travel forks (design 21):
		// oversized states commit without one and cannot be forked from.
		step.State = graphStateSnapshot(cp.State)
		if err := tx.Graph().UpdateStep(ctx, step); err != nil {
			return err
		}
		// Fold model usage for model nodes into the run + manifest.
		if oc.usage != nil {
			u := oc.usage
			run.Usage.InputTokens += u.InputTokens
			run.Usage.OutputTokens += u.OutputTokens
			run.Usage.CacheReadTokens += u.CacheReadTokens
			run.Usage.CacheWriteTokens += u.CacheWriteTokens
			run.Usage.ReasoningTokens += u.ReasoningTokens
			run.Usage.Known = run.Usage.Known && u.Known
			if err := tx.Manifests().Insert(ctx, &store.ManifestRecord{
				Scope: scope, RunID: runID, Turn: int(-step.Seq), Kind: "graph",
				Model: oc.model, EstTokens: u.InputTokens + u.OutputTokens,
				ActualInputTokens: u.InputTokens,
				StrategyVersion:   compactStrategyVersion,
				CreatedAt:         e.now(),
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

// foldError is a node output that does not fit its state field: the run
// fails (not a retryable transaction error).
type foldError struct{ error }

// graphStateSnapshotMax caps a step's stored state snapshot.
const graphStateSnapshotMax = 256 << 10

// graphStateSnapshot marshals the post-commit state for the step record;
// nil when the state is empty or over the cap.
func graphStateSnapshot(state map[string]json.RawMessage) json.RawMessage {
	if len(state) == 0 {
		return nil
	}
	b, err := json.Marshal(state)
	if err != nil || len(b) > graphStateSnapshotMax {
		return nil
	}
	return b
}

// foldNodeOutput merges a node's output into state: regular nodes fold
// into Out per its reducer; parallel/subgraph outputs are a
// {parentKey: value} map folded per key.
func foldNodeOutput(g graph.Graph, n graph.Node, state map[string]json.RawMessage, out json.RawMessage) error {
	if len(out) == 0 {
		return nil
	}
	if n.Kind == graph.KindParallel {
		// One {key: value} map per branch, applied in branch order so
		// colliding keys merge through their reducer.
		var ms []map[string]json.RawMessage
		if err := json.Unmarshal(out, &ms); err != nil {
			return err
		}
		for _, m := range ms {
			for k, v := range m {
				if err := graph.Apply(state, g.State[k], k, v); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if n.Kind == graph.KindSubgraph {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(out, &m); err != nil {
			return err
		}
		for k, v := range m {
			if err := graph.Apply(state, g.State[k], k, v); err != nil {
				return err
			}
		}
		return nil
	}
	if n.Out == "" {
		return nil
	}
	return graph.Apply(state, g.State[n.Out], n.Out, out)
}

// graphEventTx appends a graph event inside tx.
func (e *Engine) graphEventTx(tx store.Tx, run store.RunRecord, typ string, d graphNodeData) {
	e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: typ, Data: eventData(d),
	})
}

// --- nested execution -------------------------------------------------------

// branchPrefix builds the step_key prefix for a node inside a branch:
// "" at the root, else "<branch>/<node>".
func stepKey(branch, node string) string {
	if branch == "" {
		return node
	}
	return branch + "/" + node
}

// execGraphSeq runs graph g's node chain inside a branch (parallel
// branch or subgraph) against state. Completed steps replay their
// recorded outputs; running/waiting steps resume. It returns the wait
// reason when a nested node parks, or an error; reaching END returns
// ("", nil).
func (e *Engine) execGraphSeq(ctx context.Context, scope, runID string, g graph.Graph, state map[string]json.RawMessage, branch string, depth int) (string, *store.ErrorInfo) {
	if depth > 32 {
		return "", errInfo(schema.CodeInternal, "graph nesting too deep")
	}
	steps, err := e.graphStepsIndex(ctx, scope, runID)
	if err != nil {
		return "", errInfo(schema.CodeInternal, err.Error())
	}
	run, err := e.graphRunRecord(ctx, scope, runID)
	if err != nil {
		return "", errInfo(schema.CodeInternal, err.Error())
	}
	cur := g.Start
	visits := map[string]int{}
	for cur != "" {
		n := g.Effective(cur, g.Nodes[cur])
		pfx := stepKey(branch, cur)
		// The iteration is this chain's own visit count, so a re-run after a
		// crash replays recorded steps (succeeded), resumes running/waiting
		// ones and only then creates new ones.
		visits[cur]++
		iter := visits[cur]
		if max := nodeMaxVisits(n); iter > max {
			return "", errInfo(schema.CodeBudgetExhausted,
				fmt.Sprintf("node %s exceeded max visits", cur))
		}
		key := pfx + "#" + iterStr(iter)
		step := steps[key]
		var oc nodeOutcome
		switch {
		case step == nil:
			rec := &store.GraphStepRecord{
				Scope: scope, RunID: runID, StepKey: key,
				Node: cur, Iteration: iter, Branch: branch,
				Status:    store.GraphStepRunning,
				StartedAt: e.now(),
			}
			if err := e.insertGraphStep(scope, runID, rec); err != nil {
				return "", errInfo(schema.CodeInternal, err.Error())
			}
			step = rec
			steps[key] = rec
			oc = e.execNodeWithPolicy(ctx, scope, runID, run, g, n, state, step, depth)
		case step.Status == store.GraphStepSucceeded:
			if err := foldNodeOutput(g, n, state, step.Output); err != nil {
				return "", errInfo(schema.CodeInternal, err.Error())
			}
			cur = nextNode(g, n, state)
			continue
		case step.Status == store.GraphStepWaiting:
			return store.WaitInput, nil
		case step.Status == store.GraphStepFailed:
			if n.OnError != nil { // replay: the failure was routed
				cur = routeError(n.OnError, cur, errInfo(schema.CodeInternal, step.Error), state)
				continue
			}
			return "", errInfo(schema.CodeInternal,
				"graph step failed: "+step.Error)
		default: // running: resume
			oc = e.execNodeWithPolicy(ctx, scope, runID, run, g, n, state, step, depth)
		}
		if oc.park != "" {
			return oc.park, nil
		}
		if oc.err != nil {
			if e.ctx.Err() != nil || ctx.Err() != nil {
				// shutting down or cancelled: leave the step running so a
				// reopened engine resumes it instead of finding it failed
				return "", oc.err
			}
			e.failGraphStep(scope, runID, run, step, oc.err)
			if n.OnError != nil {
				cur = routeError(n.OnError, cur, oc.err, state)
				continue
			}
			return "", oc.err
		}
		out := oc.out
		if len(out) == 0 {
			out = step.Output
		}
		if err := e.completeGraphStep(scope, runID, run, step, out); err != nil {
			return "", errInfo(schema.CodeInternal, err.Error())
		}
		if oc.usage != nil {
			e.foldGraphUsage(scope, runID, step.Seq, oc.model, oc.usage)
		}
		if err := foldNodeOutput(g, n, state, out); err != nil {
			return "", errInfo(schema.CodeInternal, err.Error())
		}
		cur = nextNode(g, n, state)
	}
	return "", nil
}

// nextNode evaluates edges in order; END or no match ends the chain.
func nextNode(g graph.Graph, n graph.Node, state map[string]json.RawMessage) string {
	for _, e := range n.Next {
		if e.When == nil || e.When.Eval(state) {
			if e.To == graph.END {
				return ""
			}
			return e.To
		}
	}
	return ""
}

// execNestedNode runs a node inside a branch. It mirrors execGraphNode
// but operates on the branch state and prefix.
func (e *Engine) execNestedNode(ctx context.Context, scope, runID string, run store.RunRecord, g graph.Graph, n graph.Node, state map[string]json.RawMessage, step *store.GraphStepRecord, depth int) nodeOutcome {
	switch n.Kind {
	case graph.KindCompute:
		fn := e.cfg.Funcs[n.Func]
		if fn == nil {
			return nodeOutcome{err: errInfo(schema.CodeInternal,
				"unregistered compute func "+n.Func)}
		}
		// a func that ignores ctx still yields to a node timeout
		type res struct {
			out json.RawMessage
			err error
		}
		done := make(chan res, 1)
		st := copyState(state)
		go func() {
			out, err := fn(ctx, st)
			done <- res{out, err}
		}()
		var r res
		select {
		case r = <-done:
		case <-ctx.Done():
			r.err = ctx.Err()
		}
		if r.err != nil {
			return nodeOutcome{err: errInfo(schema.CodeInternal, r.err.Error())}
		}
		return nodeOutcome{out: r.out}
	case graph.KindInterrupt:
		return e.parkInterrupt(scope, runID, run, n, state, step)
	case graph.KindTool:
		return e.nestedToolCall(ctx, scope, runID, run, n, state, step)
	case graph.KindParallel:
		return e.execGraphParallelAt(ctx, scope, runID, run, g, n, state, step, depth)
	case graph.KindSubgraph:
		return e.execGraphSubgraphAt(ctx, scope, runID, run, g, n, state, step, depth)
	case graph.KindMap:
		return e.execGraphMapAt(ctx, scope, runID, run, g, n, state, step, depth)
	case graph.KindAgent:
		return e.execGraphAgentAt(ctx, scope, runID, run, g, n, state, step)
	case graph.KindModel:
		return e.execGraphModelAt(ctx, scope, runID, run, g, n, state, step)
	}
	return nodeOutcome{err: errInfo(schema.CodeInternal,
		"unknown graph node kind "+string(n.Kind))}
}

// --- shared step helpers ----------------------------------------------------

var graphSeqMu sync.Mutex // serializes nested step seq allocation

// insertGraphStep records a nested step and emits graph.node_started.
func (e *Engine) insertGraphStep(scope, runID string, rec *store.GraphStepRecord) error {
	graphSeqMu.Lock()
	defer graphSeqMu.Unlock()
	return e.transact(context.Background(), func(tx store.Tx) error {
		run, err := tx.Runs().Get(context.Background(), scope, runID)
		if err != nil {
			return err
		}
		if err := tx.Graph().InsertStep(context.Background(), rec); err != nil {
			return err
		}
		e.graphEventTx(tx, run, schema.EventGraphNodeStarted, graphNodeData{
			Node: rec.Node, StepKey: rec.StepKey, Branch: rec.Branch})
		return nil
	})
}

// completeGraphStep marks a nested step succeeded and emits
// graph.node_completed.
func (e *Engine) completeGraphStep(scope, runID string, run store.RunRecord, step *store.GraphStepRecord, out json.RawMessage) error {
	fin := e.now()
	step.Status = store.GraphStepSucceeded
	step.Output = out
	step.FinishedAt = &fin
	return e.transact(context.Background(), func(tx store.Tx) error {
		if err := tx.Graph().UpdateStep(context.Background(), step); err != nil {
			return err
		}
		e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{
			Node: step.Node, StepKey: step.StepKey, Branch: step.Branch,
			Status: store.GraphStepSucceeded})
		return nil
	})
}

// failGraphStep marks a nested step failed and emits the event.
func (e *Engine) failGraphStep(scope, runID string, run store.RunRecord, step *store.GraphStepRecord, einfo *store.ErrorInfo) {
	fin := e.now()
	step.Status = store.GraphStepFailed
	step.Error = einfo.Message
	step.FinishedAt = &fin
	_ = e.transact(context.Background(), func(tx store.Tx) error {
		if err := tx.Graph().UpdateStep(context.Background(), step); err != nil {
			return err
		}
		e.graphEventTx(tx, run, schema.EventGraphNodeCompleted, graphNodeData{
			Node: step.Node, StepKey: step.StepKey, Branch: step.Branch,
			Status: store.GraphStepFailed, Error: einfo.Message})
		return nil
	})
}

func (e *Engine) graphStepsIndex(ctx context.Context, scope, runID string) (map[string]*store.GraphStepRecord, error) {
	steps := map[string]*store.GraphStepRecord{}
	err := e.readTx(ctx, func(tx store.Tx) error {
		list, err := tx.Graph().ListSteps(ctx, scope, runID)
		if err != nil {
			return err
		}
		for i := range list {
			steps[list[i].StepKey] = &list[i]
		}
		return nil
	})
	return steps, err
}

func (e *Engine) graphRunRecord(ctx context.Context, scope, runID string) (store.RunRecord, error) {
	var run store.RunRecord
	err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		run, err = tx.Runs().Get(ctx, scope, runID)
		return err
	})
	return run, err
}

func iterStr(i int) string {
	return fmt.Sprintf("%d", i)
}

// ExtGraphState is the definition extension carrying host-provided
// state for a graph run (a JSON object). Only "$"-prefixed keys are taken
// (e.g. the platform's trusted {{$user.*}}), so a host value can never
// shadow a key the graph itself writes or seeds.
const ExtGraphState = "threads3.graph_state"

// initialGraphState is the state a graph run starts with: the input text,
// the graph's InitState values and the definition's host state.
func initialGraphState(g graph.Graph, input json.RawMessage, def agent.Definition) map[string]json.RawMessage {
	st := map[string]json.RawMessage{graph.ImplicitInputKey: input}
	for k, v := range g.InitState {
		st[k] = v
	}
	var host map[string]json.RawMessage
	if raw, ok := def.Extensions[ExtGraphState]; ok && json.Unmarshal(raw, &host) == nil {
		for k, v := range host {
			if strings.HasPrefix(k, "$") {
				st[k] = v
			}
		}
	}
	return st
}
