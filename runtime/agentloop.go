package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// The agent turn loop on agentkit (design 23 R4, behind
// the engine's only agent turn loop): one agentkit thread per
// run, checkpointed in the engine store (scope "kernel-agent"); every
// model and tool step is projected into the domain tables (messages,
// events, the run's turn) in the transaction that records the step
// (agentkit.WithCommit), so APIs and UIs read the same rows as before.

// agentRun identifies the run an agentkit step belongs to (run-time
// context of the invocation).
type agentRun struct {
	scope, taskID, runID string
	// activity is when active time was last folded into the run (each
	// projected step adds the time since).
	activity *time.Time
}

// budgetHit records the budget that ended the thread (the worker then
// runs the engine's wrap-up turn).
var budgetHit = kernel.NewChannel[string]("engine_budget_hit")

// engineBudget is the engine's budget check before every model call: on
// exhaustion the thread ends and the worker runs wrapUpTurn (one
// tool-free summary call, then failed/budget_exhausted).
type engineBudget struct{ e *Engine }

func (engineBudget) Name() string { return "engine_budget" }
func (engineBudget) Channels() []kernel.ChannelDef {
	// mwState: tools and wrappers write middleware state even without a chain
	return []kernel.ChannelDef{budgetHit, compacted, mwState}
}

// compacted marks a step that replaced the thread's messages with the
// context compactNow already wrote to the tables (projection skips it).
var compacted = kernel.NewChannel[int64]("engine_compacted")

// chainInfoFor describes a definition's middleware chain: the kernel
// capabilities, then the host agentkit middleware.
func (e *Engine) chainInfoFor(def agent.Definition) (ChainInfo, bool) {
	caps, host, _ := e.capabilities(def)
	if len(caps)+len(host) == 0 {
		return ChainInfo{}, false
	}
	return agentkit.DescribeChain(append(caps, host...)), true
}

// compact runs the engine's context compaction when the active context
// is near the model's window: compactNow commits the summary and the new
// context start; the thread then continues from the tables' context.
// ended reports that the run was finalized (compaction impossible/failed).
func (b engineBudget) compact(ctx context.Context, ar agentRun, c *agentkit.Context, run store.RunRecord) (ended bool, err error) {
	e := b.e
	m, err := e.resolveModel(run.Definition.Model)
	if err != nil {
		return false, err
	}
	var msgs []store.MessageRecord
	if err := e.readTx(ctx, func(tx store.Tx) (err error) { msgs, err = e.msgs(tx).List(ctx, ar.scope, ar.runID); return }); err != nil {
		return false, err
	}
	var active []store.MessageRecord
	for _, mr := range msgs {
		if mr.Seq >= run.ContextStartSeq {
			active = append(active, mr)
		}
	}
	est := e.estimateContext(ctx, ar.scope, ar.runID, active)
	if !compactionNeeded(est, int64(run.Definition.MaxOutputTokens), int64(m.Capabilities().MaxContext)) {
		return false, nil
	}
	activity := e.now()
	if ar.activity != nil {
		activity = *ar.activity
	}
	if e.compactNow(ctx, ar.scope, ar.runID, run.Version, run, active, m, est, &activity) {
		return true, nil
	}
	var cur store.RunRecord
	if err := e.readTx(ctx, func(tx store.Tx) (err error) {
		if cur, err = tx.Runs().Get(ctx, ar.scope, ar.runID); err != nil {
			return err
		}
		msgs, err = e.msgs(tx).List(ctx, ar.scope, ar.runID)
		return err
	}); err != nil {
		return false, err
	}
	hist := []schema.Message{{ID: agentkit.RemoveAll}}
	for _, mr := range msgs {
		if mr.Seq >= cur.ContextStartSeq {
			hist = append(hist, mr.Message)
		}
	}
	c.Write(agentkit.Messages.Set(hist), compacted.Set(cur.ContextStartSeq))
	return false, nil
}

func (b engineBudget) BeforeModel(ctx context.Context, c *agentkit.Context) error {
	ar, ok := kernel.ContextAs[agentRun](ctx)
	if !ok {
		return nil
	}
	var run store.RunRecord
	if err := b.e.readTx(ctx, func(tx store.Tx) (err error) { run, err = tx.Runs().Get(ctx, ar.scope, ar.runID); return }); err != nil {
		return err
	}
	if ar.activity != nil && b.e.now().After(*ar.activity) {
		run.ActiveTime += b.e.now().Sub(*ar.activity)
	}
	if msg := b.e.budgetExceeded(&run); msg != "" {
		c.Write(budgetHit.Set(msg))
		c.JumpTo(agentkit.JumpEnd)
		return nil
	}
	ended, err := b.compact(ctx, ar, c, run)
	if err != nil {
		return err
	}
	if ended {
		c.Write(runEndChannel.Set(runEnd{Finalized: true}))
		c.JumpTo(agentkit.JumpEnd)
	}
	return nil
}

const agentSaverScope = "kernel-agent"

// steerMsgPrefix marks a steered input folded into a thread: message id
// = prefix + input id (deterministic, so a re-run never adds it twice).
const steerMsgPrefix = "input-"

// engineSteer serves the engine's accepted steer inputs as the agentkit
// steer queue; projecting the folded message marks the input applied in
// the same transaction (Ack is a no-op).
type engineSteer struct{ e *Engine }

func splitThread(thread string) (scope, runID string) {
	i := strings.LastIndex(thread, "/")
	if i < 0 {
		return "", thread
	}
	return thread[:i], thread[i+1:]
}

func (s engineSteer) Push(context.Context, string, schema.Message) error {
	return errors.New("runtime: steer through Engine.Steer")
}

func (s engineSteer) Pending(ctx context.Context, thread string) ([]schema.Message, error) {
	scope, runID := splitThread(thread)
	var ins []store.InputRecord
	err := s.e.readTx(ctx, func(tx store.Tx) (err error) {
		ins, err = tx.Inputs().AcceptedSteer(ctx, scope, runID)
		return err
	})
	out := make([]schema.Message, len(ins))
	for i, in := range ins {
		out[i] = schema.Message{ID: steerMsgPrefix + in.ID, Role: schema.RoleUser, Content: in.Content, CreatedAt: in.CreatedAt}
	}
	return out, err
}

func (engineSteer) Ack(context.Context, string, []string) error { return nil }

// agentFor builds the agentkit agent of a run's definition.
func (e *Engine) agentFor(run store.RunRecord) (*agentkit.Agent, error) {
	def := run.Definition
	m, err := e.resolveModel(def.Model)
	if err != nil {
		return nil, err
	}
	// the definition's tools, resolved per use and run through runTool
	// (tools agentkit middleware bundle are added by agentkit itself)
	caps, host, suppressed := e.capabilities(def)
	var tools []tool.Tool
	seen := map[string]bool{}
	// names the middleware bundles join through it (agentkit refuses a tool
	// twice); toolFor decides which implementation answers
	for _, m := range append(slices.Clone(caps), host...) {
		if tp, ok := m.(agentkit.ToolProvider); ok {
			for _, t := range tp.Tools() {
				seen[t.Spec().Name] = true
			}
		}
	}
	add := func(n string) {
		if !seen[n] && !suppressed[n] {
			seen[n] = true
			tools = append(tools, engineTool{e: e, def: def, name: n})
		}
	}
	// registry tools the definition grants in registry order (as the
	// engine offers them), then those its middleware bundles, then names
	// nothing provides (they answer "unknown tool")
	grant := map[string]bool{}
	for _, n := range def.Tools {
		grant[n] = true
		if n == "task" {
			grant["task_output"] = true
		}
	}
	if len(def.Handoffs) > 0 {
		grant[handoffName] = true
	}
	for _, d := range e.tools.Defs() {
		if grant[d.Name] {
			add(d.Name)
		}
	}
	for _, n := range def.Tools {
		add(n)
	}
	if grant["task_output"] {
		add("task_output")
	}
	if grant[handoffName] {
		add(handoffName)
	}
	if def.Output != nil {
		tools = append(tools, outputTool{def.Output})
	}
	mws := []agentkit.Middleware{engineBudget{e}, toolGuard{e: e, def: def}, engineOutput{e: e, def: def}}
	mws = append(append(mws, caps...), host...)
	mws = append(mws, offerRecorder{}) // innermost: sees the final request
	return agentkit.New(engineModel{e: e, def: def, primary: m}, agentkit.WithName(def.Name), agentkit.WithSystemPrompt(e.systemPrompt(run)), agentkit.WithTools(tools...),
		agentkit.WithMiddleware(mws...), agentkit.WithMaxSteps(1<<20),
		agentkit.WithCheckpointer(storesaver.New(e.store, agentSaverScope, storesaver.WithoutLeases())),
		agentkit.WithModelSettings(agentkit.ModelSettings{MaxOutputTokens: def.MaxOutputTokens, Temperature: def.Temperature,
			TopP: def.TopP, Stop: def.Stop, Thinking: def.Thinking}),
		agentkit.WithSteering(engineSteer{e}), agentkit.WithCommit(e.projectStep), agentkit.WithoutEffectGuard(),
		agentkit.WithObserver(e.observe),
		// tools agentkit middleware provide (deep's file tools, execute,
		// task, ...) run through the engine's dispatch like registry tools:
		// dispatching records, unknown-outcome reconciliation, offload
		agentkit.WithToolWrapper(func(t tool.Tool) tool.Tool { return engineTool{e: e, def: def, name: t.Spec().Name} }),
		// a routed model leads the definition's fallback chain
		agentkit.WithModels(func(n string) (model.Model, bool) {
			rm, err := e.resolveModel(n)
			if err != nil {
				return nil, false
			}
			return engineModel{e: e, def: def, primary: rm, routed: n}, true
		}),
		// consecutive read-only calls run together (≤ maxParallelReadOnly),
		// every other call alone, in reply order — like preparedGroups
		agentkit.WithToolBatches(func(pending []agentkit.ToolUse) int {
			n := 0
			for _, u := range pending {
				t, ok := e.toolFor(def, u.Name)
				if !ok || t.Spec().Effect != tool.EffectReadOnly || n == maxParallelReadOnly {
					break
				}
				n++
			}
			return max(n, 1)
		}),
		agentkit.WithAfterCommit(e.afterStep))
}

// parkApprovalsTx turns the thread's approval interrupts into the
// engine's pending call + approval rows (so Decide, pending lists and
// approval TTLs work unchanged).
func (e *Engine) parkApprovalsTx(ctx context.Context, tx store.Tx, run store.RunRecord, reqs map[string]agentkit.ApprovalRequest) error {
	ttl := run.Definition.Policy.ApprovalTTL
	if ttl <= 0 {
		ttl = policy.DefaultApprovalTTL
	}
	for _, req := range reqs {
		if _, err := tx.Calls().Get(ctx, run.Scope, req.CallID); err == nil {
			continue
		} else if schema.CodeOf(err) != schema.CodeNotFound {
			return err
		}
		turn, idx, err := e.callPlace(ctx, tx, run, req.CallID)
		if err != nil {
			return err
		}
		call := store.CallRecord{Scope: run.Scope, RunID: run.ID, Turn: turn, Idx: idx, CallID: req.CallID, Name: req.Tool, Input: req.Args,
			ArgsHash: hashJSON(req.Args), Status: store.CallAwaitingApproval, Attempt: 1, UpdatedAt: e.now()}
		if t, ok := e.tools.Get(req.Tool); ok {
			call.Effect, call.Idempotent = t.Spec().Effect, t.Spec().Idempotent
		}
		if err := tx.Calls().Insert(ctx, &call); err != nil {
			return err
		}
		expires := e.now().Add(ttl)
		if err := tx.Approvals().Create(ctx, &store.ApprovalRecord{Scope: run.Scope, CallID: call.CallID, RunID: run.ID,
			ArgsHash: call.ArgsHash, Decision: store.ApprovalPending, Version: 1, ExpiresAt: &expires}); err != nil {
			return err
		}
		e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: schema.EventToolProposed,
			Data: eventData(toolData{CallID: call.CallID, Name: call.Name})})
		e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: schema.EventApprovalRequested,
			Data: eventData(approvalData{CallID: call.CallID, Name: call.Name, Reason: req.Description})})
	}
	return nil
}

// decisionsFor answers a thread's pending approvals from the settled call
// rows (approved → approve, with the reviewer's edit; denied → reject with
// the stored denial); ok is false while any is still undecided.
func (e *Engine) decisionsFor(ctx context.Context, scope string, interrupts []kernel.PendingInterrupt) (agentkit.Input, bool, error) {
	reqs := agentkit.Requests(&agentkit.Result{Interrupts: interrupts})
	answers := map[string]any{}
	for _, it := range interrupts {
		req, ok := reqs[it.ID]
		if !ok {
			// not an approval: a js_eval call an earlier version parked on its
			// nested approvals, all settled now — it runs again
			answers[it.ID] = true
			continue
		}
		var call store.CallRecord
		if err := e.readTx(ctx, func(tx store.Tx) (gerr error) { call, gerr = tx.Calls().Get(ctx, scope, req.CallID); return }); err != nil {
			return nil, false, err
		}
		switch call.Status {
		case store.CallPrepared, store.CallSucceeded, store.CallFailed:
			if call.Note == noteEditedByReviewer {
				answers[it.ID] = agentkit.Decision{Type: agentkit.Edit, Args: call.Input}
			} else {
				answers[it.ID] = agentkit.Decision{Type: agentkit.Approve}
			}
		case store.CallDenied:
			msg := ""
			if call.Result != nil {
				msg = textOfResult(*call.Result)
			}
			answers[it.ID] = agentkit.Decision{Type: agentkit.Reject, Message: msg}
		default:
			return nil, false, nil // still undecided
		}
	}
	return kernel.ResumeEach(answers), true, nil
}

func textOfResult(r tool.Result) string {
	var b []byte
	for _, bl := range r.Content {
		b = append(b, bl.Text...)
	}
	return string(b)
}

// stepSink holds a run's events of the step being committed for the
// EventSink (the last attempt's buffer wins).
var stepSink sync.Map // run id → *[]schema.Event

// invokeAgent runs the thread to its next stop.
func (e *Engine) invokeAgent(ctx context.Context, a *agentkit.Agent, thread string, in agentkit.Input, inv agentkit.InvokeOption, _, _, _ string) (*agentkit.Result, error) {
	return a.Invoke(ctx, thread, in, inv)
}

// observe records what middleware emit (agentkit.Emit) as engine events,
// synchronously: notes → middleware.applied, guard traces → hook.ran /
// hook.error, hook timings → middleware.timing.
func (e *Engine) observe(ctx context.Context, v any) {
	ar, ok := kernel.ContextAs[agentRun](ctx)
	if !ok {
		return
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return
	}
	var n struct {
		Note   *agentkit.Note   `json:"middleware_note"`
		Traces []hooks.Trace    `json:"hook_traces"`
		Timing *agentkit.Timing `json:"hook_timing"`
	}
	if json.Unmarshal(raw, &n) != nil {
		return
	}
	for _, tr := range n.Traces {
		typ := schema.EventHookRan
		if tr.Err != "" {
			typ = schema.EventHookError
		}
		e.emitEvent(ctx, ar.scope, ar.taskID, ar.runID, typ, eventData(tr))
	}
	if t := n.Timing; t != nil && !strings.HasPrefix(t.Middleware, "engine_") && t.Middleware != "steering" {
		// the hook belongs to the model call being prepared: the run's next turn
		turn := 0
		_ = e.readTx(ctx, func(tx store.Tx) error {
			r, err := tx.Runs().Get(ctx, ar.scope, ar.runID)
			turn = r.Turn + 1
			return err
		})
		e.recordEvent(&schema.Event{Scope: ar.scope, TaskID: ar.taskID, RunID: ar.runID, Type: schema.EventMiddlewareTiming,
			Data: eventData(map[string]any{"turn": turn, "total_ms": t.MS, "slow": []agentkit.Timing{*t}})})
	}
	if n.Note != nil {
		decision := DecisionNote
		if n.Note.Denied != "" {
			decision = DecisionDenied
		}
		e.recordMiddlewareNotes(ar.scope, ar.taskID, ar.runID, []MiddlewareNote{{Middleware: n.Note.Middleware, Hook: n.Note.Hook, Note: n.Note.Note, Decision: decision}})
	}
}

// cancelRequested reports whether the run carries a cancel request.
func (e *Engine) cancelRequested(scope, runID string) bool {
	var req bool
	_ = e.readTx(context.WithoutCancel(e.ctx), func(tx store.Tx) error {
		r, err := tx.Runs().Get(context.WithoutCancel(e.ctx), scope, runID)
		req = err == nil && r.CancelRequested
		return err
	})
	return req
}

// agentkitWorker drives a claimed agent run on its agentkit thread.
func (e *Engine) agentkitWorker(ctx context.Context, scope, runID string) {
	var run store.RunRecord
	var msgs []store.MessageRecord
	if err := e.readTx(ctx, func(tx store.Tx) (err error) {
		if run, err = tx.Runs().Get(ctx, scope, runID); err != nil {
			return err
		}
		msgs, err = e.msgs(tx).List(ctx, scope, runID)
		return err
	}); err != nil {
		e.log.Error("agentkit worker read", "run", runID, "err", err)
		return
	}
	a, err := e.agentFor(run)
	if err != nil {
		e.failRun(scope, runID, err)
		return
	}
	thread := scope + "/" + runID
	in := agentkit.Continue()
	snap, serr := a.State(ctx, thread)
	if serr == nil && len(snap.Interrupts) == 0 && len(snap.Next) == 0 {
		// the thread ended and the run was queued again (a sub-agent's
		// notification, ...): a new round folds the queued input in
		in = kernel.Values()
	}
	if serr == nil && len(snap.Interrupts) > 0 {
		var ready bool
		if in, ready, err = e.decisionsFor(ctx, scope, snap.Interrupts); err != nil || !ready {
			if err != nil {
				e.failRun(scope, runID, err)
			}
			return
		}
	}
	if errors.Is(serr, kernel.ErrNoThread) {
		// a new thread starts from the run's active context in the tables;
		// a context ending in proposed tool calls resumes right after the
		// model step, so those calls run (or wait) from their records
		var hist []schema.Message
		for _, mr := range msgs {
			if mr.Seq >= run.ContextStartSeq {
				hist = append(hist, mr.Message)
			}
		}
		// agentkit middleware state carried over from the task's earlier runs
		carried, err := e.loadTaskState(ctx, run)
		if err != nil {
			e.failRun(scope, runID, err)
			return
		}
		seed := append([]kernel.Write{agentkit.Messages.Set(hist)}, carried...)
		if n := len(hist); n > 0 && hist[n-1].Role == schema.RoleAssistant && len(agentkit.PendingToolUses(hist)) > 0 {
			if _, err := a.Graph().UpdateState(ctx, kernel.Thread(thread), "model", seed...); err != nil {
				e.failRun(scope, runID, err)
				return
			}
		} else {
			in = kernel.Values(seed...)
		}

	}
	activity := e.now()
	ctx = WithPrincipal(ctx, run.Principal) // tools act for the run's principal
	inv := agentkit.WithContext(agentRun{scope: scope, taskID: run.TaskID, runID: runID, activity: &activity})
	res, err := e.invokeAgent(ctx, a, thread, in, inv, scope, run.TaskID, runID)
	// a step whose transaction conflicted was not recorded: run it again
	for try := 0; err != nil && schema.CodeOf(err) == schema.CodeStateConflict && try < 3 && ctx.Err() == nil; try++ {
		res, err = e.invokeAgent(ctx, a, thread, agentkit.Continue(), inv, scope, run.TaskID, runID)
	}
	if e.ctx.Err() != nil {
		return // closing: the run stays for recovery
	}
	if err != nil {
		if errors.Is(err, errRunEnded) {
			e.publishRunEvents(scope, runID)
			return
		}
		if ctx.Err() != nil || errors.Is(err, errCancelRequested) {
			// a cancel request ends the run; a stopped worker without one
			// (the engine shutting down) leaves it for recovery
			if errors.Is(err, errCancelRequested) || e.cancelRequested(scope, runID) {
				e.cancelRun(scope, runID)
			}
			return
		}
		e.failRun(scope, runID, err)
		return
	}
	if _, hit := budgetHit.Lookup(res.State); hit && !res.Interrupted() {
		var version int64
		if err := e.readTx(ctx, func(tx store.Tx) error {
			cur, err := tx.Runs().Get(ctx, scope, runID)
			version = cur.Version
			return err
		}); err != nil {
			e.failRun(scope, runID, err)
			return
		}
		e.wrapUpTurn(ctx, scope, runID, version, &activity)
		e.publishRunEvents(scope, runID)
		return
	}
	var fx finalizeEffects
	err = e.transact(ctx, func(tx store.Tx) error {
		cur, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		switch {
		case store.TerminalRun(cur.Status):
			return nil // finalized while this worker ran (a cancel taken by another worker)
		case cur.CancelRequested:
			return e.finalizeTx(ctx, tx, &cur, store.RunCancelled, "", nil, &fx)
		}
		e.accActive(&cur, &activity)
		if res.Interrupted() {
			if err := e.parkApprovalsTx(ctx, tx, cur, agentkit.Requests(res)); err != nil {
				return err
			}
			e.setStatusTx(tx, &cur, store.RunWaiting, store.WaitApproval, fmt.Sprintf("%d call(s) await approval", len(res.Interrupts)))
			cur.UpdatedAt = e.now()
			return tx.Runs().Update(ctx, &cur, cur.Version)
		}
		if err := e.saveTaskStateTx(ctx, tx, cur, res.State); err != nil {
			return err
		}
		if h, ok := handoffChannel.Lookup(res.State); ok {
			return e.handoffTx(ctx, tx, &cur, h, &fx)
		}
		if end, ok := runEndChannel.Lookup(res.State); ok {
			if end.Finalized {
				return nil // the run already ended (compaction)
			}
			if end.Error != nil {
				return e.finalizeTx(ctx, tx, &cur, store.RunFailed, end.Result, end.Error, &fx)
			}
			cur.Output = end.Output
			return e.finalizeTx(ctx, tx, &cur, store.RunSucceeded, end.Result, nil, &fx)
		}
		// background sub-agents still running: wait for them (bgwait.go)
		if n, err := activeChildrenTx(ctx, tx, scope, runID); err != nil {
			return err
		} else if n > 0 {
			e.setStatusTx(tx, &cur, store.RunWaiting, store.WaitSubagents, fmt.Sprintf("%d background sub-agent(s) running", n))
			cur.UpdatedAt = e.now()
			return tx.Runs().Update(ctx, &cur, cur.Version)
		}
		return e.finalizeTx(ctx, tx, &cur, store.RunSucceeded, res.Text(), nil, &fx)
	})
	if err != nil {
		e.failRun(scope, runID, err)
		return
	}
	e.applyFinalizeEffects(&fx)
	e.publishRunEvents(scope, runID)
}
