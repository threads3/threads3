package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// workerStep selects the worker's next action.
type workerStep int

const (
	stepExit   workerStep = iota // leave the worker
	stepExec                     // execute prepared calls of the batch
	stepModel                    // perform a model turn
	stepLoop                     // re-run the boundary tx
	stepWrapUp                   // budget exhausted: one tool-free summary turn, then fail
)

// worker drives one claimed run through its turn loop until it exits:
// finalized, parked in waiting, or superseded by steering/cancel.
func (e *Engine) worker(scope, runID string) {
	defer e.wg.Done()
	defer func() { <-e.sem; e.notify() }()

	ctx, cancel := context.WithCancel(e.ctx)
	reg := e.registerWork(runID, cancel)
	e.workMu.Lock()
	if e.workScope == nil {
		e.workScope = map[string]string{}
	}
	e.workScope[runID] = scope
	e.workMu.Unlock()
	defer func() {
		e.unregisterWork(runID, reg)
		historyEdits.Delete(runID)
		cancel()
	}()

	// Graph-driven runs skip the agent turn loop entirely.
	var def agent.Definition
	if err := e.readTx(ctx, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		def = run.Definition
		return nil
	}); err != nil {
		e.log.Error("worker def", "run", runID, "err", err)
		return
	}
	if def.Graph != "" {
		e.graphWorker(ctx, scope, runID)
		return
	}

	// activity marks when the worker started holding the run; each
	// decision/boundary transaction folds elapsed time into
	// RunRecord.ActiveTime so queued and waiting time never counts.
	if !e.cfg.LegacyTurnLoop {
		e.agentkitWorker(ctx, scope, runID)
		return
	}
	activity := e.now()
	e.kernelWorker(ctx, scope, runID, &activity)
}

// accActive folds wall time held by the worker into the run's ActiveTime.
func (e *Engine) accActive(run *store.RunRecord, since *time.Time) {
	now := e.now()
	if now.After(*since) {
		run.ActiveTime += now.Sub(*since)
	}
	*since = now
}

// budgetExceeded names the first exceeded budget dimension, or "".
// Token budgets are skipped when cumulative usage is unknown.
func (e *Engine) budgetExceeded(run *store.RunRecord) string {
	b := run.Definition.Budget
	if run.Turn >= b.MaxTurns {
		return fmt.Sprintf("budget exhausted: max_turns %d reached", b.MaxTurns)
	}
	if b.MaxActiveTime > 0 && run.ActiveTime >= b.MaxActiveTime {
		return fmt.Sprintf("budget exhausted: max_active_time %s exceeded (%s)",
			b.MaxActiveTime, run.ActiveTime)
	}
	if run.Usage.Known {
		in := run.Usage.InputTokens + run.Usage.CacheReadTokens + run.Usage.CacheWriteTokens
		if b.MaxInputTokens > 0 && in >= b.MaxInputTokens {
			return fmt.Sprintf("budget exhausted: max_input_tokens %d exceeded (%d)",
				b.MaxInputTokens, in)
		}
		out := run.Usage.OutputTokens + run.Usage.ReasoningTokens
		if b.MaxOutputTokens > 0 && out >= b.MaxOutputTokens {
			return fmt.Sprintf("budget exhausted: max_output_tokens %d exceeded (%d)",
				b.MaxOutputTokens, out)
		}
	}
	return ""
}

// boundary applies accepted steer inputs, checks cancellation, resolves
// the current tool-call batch state and decides the next step. It returns
// the step and the run version to CAS the decision commit against.
func (e *Engine) boundary(ctx context.Context, scope, runID string, activity *time.Time) (workerStep, int64, error) {
	var step workerStep
	var version int64
	var fx finalizeEffects
	// transactRetry is safe: the callback performs only DB reads and
	// dedup-guarded/CAS writes (message appends re-check via
	// batchResultApplied, steers re-check AcceptedSteer, child cancels
	// no-op on terminal runs), re-reads the run and every call on each
	// attempt, and carries no state across attempts — step/version/fx
	// reset. accActive advances *activity monotonically so it never
	// double-counts.
	err := e.transactRetry(ctx, func() {
		step, version, fx = stepExit, 0, finalizeEffects{}
	}, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		if store.TerminalRun(run.Status) {
			step = stepExit
			return nil
		}
		if run.CancelRequested && (run.Status == store.RunQueued || run.Status == store.RunRunning) {
			// Cancelled while a worker was mid-flight; the scheduler
			// re-claimed the run to finalize it here. Checked before the
			// batch so remaining prepared calls are never dispatched;
			// dangling tool_use blocks are sanitized on task continuation.
			step = stepExit
			return e.finalizeTx(ctx, tx, &run, store.RunCancelled, "", nil, &fx)
		}
		if run.Status != store.RunRunning {
			step = stepExit
			return nil
		}
		e.accActive(&run, activity)

		// Resolve the current tool-call batch FIRST: a steer must never
		// insert a user message between an assistant tool_use message
		// and its tool_result message (providers reject that).
		calls, err := tx.Calls().ListByRun(ctx, scope, runID)
		if err != nil {
			return err
		}
		var batch []store.CallRecord
		for _, c := range calls {
			if c.Turn == run.Turn {
				batch = append(batch, c)
			}
		}
		if len(batch) > 0 {
			pending, park := false, ""
			for _, c := range batch {
				switch c.Status {
				case store.CallPrepared:
					pending = true
				case store.CallAwaitingApproval:
					park = store.WaitApproval
				case store.CallUnknown, store.CallDispatching:
					// Dispatching here means a previous attempt left
					// the call in-flight; park for reconciliation.
					park = store.WaitReconcile
				}
			}
			if pending {
				step = stepExec
				version = run.Version
				return nil
			}
			if park != "" {
				e.setStatusTx(tx, &run, store.RunWaiting, park, "awaiting calls")
				run.UpdatedAt = e.now()
				step = stepExit
				return tx.Runs().Update(ctx, &run, run.Version)
			}
			// Batch resolved; append the tool_result message once.
			if !e.batchResultApplied(ctx, tx, scope, runID, batch) {
				if err := e.appendToolResultTx(ctx, tx, &run, batch); err != nil {
					return err
				}
				run.UpdatedAt = e.now()
				if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
					return err
				}
				step = stepLoop
				// design 22 F4: a successful handoff ends this run and
				// starts the target agent's on the same task
				if h, ok := handoffIn(batch); ok && len(run.Definition.Handoffs) > 0 {
					step = stepExit
					return e.handoffTx(ctx, tx, &run, h, &fx)
				}
				return nil
			}
		}

		if run.CancelRequested {
			step = stepExit
			return e.finalizeTx(ctx, tx, &run, store.RunCancelled, "", nil, &fx)
		}

		// Apply accepted steers only right before the model turn, so text
		// folds into the trailing tool_result user message.
		steers, err := tx.Inputs().AcceptedSteer(ctx, scope, runID)
		if err != nil {
			return err
		}
		for _, in := range steers {
			if err := e.applySteerTx(ctx, tx, &run, in); err != nil {
				return err
			}
		}
		if len(steers) > 0 {
			run.UpdatedAt = e.now()
			if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
				return err
			}
		}

		// Enforce budgets before every model call. Exhaustion grants one
		// tool-free wrap-up turn so the user learns what was done and
		// what remains; the run then fails with budget_exhausted.
		if msg := e.budgetExceeded(&run); msg != "" {
			step = stepWrapUp
			version = run.Version
			return nil
		}
		// Token budgets cannot be checked while usage is unknown; surface
		// that once per run instead of treating unknown as zero.
		if !run.Usage.Known && e.markUsageUnknown(run.ID) {
			e.appendEventTx(tx, &schema.Event{
				Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
				Type: schema.EventBudgetUpdated,
				Data: eventData(struct {
					UsageUnknown bool `json:"usage_unknown"`
				}{true}),
			})
		}
		step = stepModel
		version = run.Version
		return nil
	})
	if err == nil {
		e.applyFinalizeEffects(&fx)
	}
	return step, version, err
}

// applySteerTx folds an accepted steer input into the message log: text is
// appended to a trailing user (tool_result) message to keep alternation;
// otherwise a new user message is appended.
func (e *Engine) applySteerTx(ctx context.Context, tx store.Tx, run *store.RunRecord, in store.InputRecord) error {
	msgs, err := e.msgs(tx).List(ctx, run.Scope, run.ID)
	if err != nil {
		return err
	}
	if n := len(msgs); n > 0 && msgs[n-1].Message.Role == schema.RoleUser {
		if err := e.msgs(tx).AppendBlocks(ctx, run.Scope, run.ID,
			msgs[n-1].Seq, in.Content); err != nil {
			return err
		}
	} else {
		seq, err := e.msgs(tx).NextSeq(ctx, run.Scope, run.ID)
		if err != nil {
			return err
		}
		if err := e.msgs(tx).Append(ctx, &store.MessageRecord{
			RunID: run.ID, Seq: seq,
			Message: schema.Message{ID: id.New("msg"), Role: schema.RoleUser,
				Content: in.Content, CreatedAt: e.now()},
		}); err != nil {
			return err
		}
	}
	if _, err := tx.Inputs().UpdateStatus(ctx, run.Scope, in.ID,
		[]string{store.InputAccepted}, store.InputApplied); err != nil {
		return err
	}
	e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventInputApplied,
		Data: eventData(inputData{InputID: in.ID, Mode: store.InputSteer}),
	})
	return nil
}

// batchResultApplied reports whether the tool_result user message for the
// batch was already appended. It looks at every stored message, not just
// the last: a middleware HistoryEdit may have folded the result message
// into a summary that now ends the context (call ids are unique).
func (e *Engine) batchResultApplied(ctx context.Context, tx store.Tx, scope, runID string, batch []store.CallRecord) bool {
	msgs, err := e.msgs(tx).List(ctx, scope, runID)
	if err != nil || len(msgs) == 0 {
		return false
	}
	got := map[string]bool{}
	for _, mr := range msgs {
		if mr.Message.Role != schema.RoleUser {
			continue
		}
		for _, b := range mr.Message.Content {
			if b.Type == schema.BlockToolResult {
				got[b.ToolCallID] = true
			}
		}
	}
	for _, c := range batch {
		if !got[c.CallID] {
			return false
		}
	}
	return true
}

// appendToolResultTx appends the batch's tool_result user message in
// tool_use order.
func (e *Engine) appendToolResultTx(ctx context.Context, tx store.Tx, run *store.RunRecord, batch []store.CallRecord) error {
	var blocks []schema.Block
	for _, c := range batch {
		b := schema.Block{
			Type:       schema.BlockToolResult,
			ToolCallID: c.CallID,
		}
		if c.Result != nil {
			b.IsError = c.Result.IsError
			b.Content = c.Result.Content
		} else {
			b.IsError = true
			b.Content = []schema.Block{{Type: schema.BlockText,
				Text: "no result recorded"}}
		}
		blocks = append(blocks, b)
	}
	seq, err := e.msgs(tx).NextSeq(ctx, run.Scope, run.ID)
	if err != nil {
		return err
	}
	return e.msgs(tx).Append(ctx, &store.MessageRecord{
		RunID: run.ID, Seq: seq,
		Message: schema.Message{ID: id.New("msg"), Role: schema.RoleUser,
			Content: blocks, CreatedAt: e.now()},
	})
}

// maxParallelReadOnly bounds a group of consecutive read_only calls.
const maxParallelReadOnly = 4

// preparedGroups lists the run's prepared calls in idx order, grouped:
// consecutive read_only calls form one (concurrent) group, every other
// call is a group of its own (run sequentially).
func (e *Engine) preparedGroups(ctx context.Context, scope, runID string) ([][]store.CallRecord, error) {
	var batch []store.CallRecord
	if err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		batch, err = tx.Calls().ListByRun(ctx, scope, runID)
		return err
	}); err != nil {
		return nil, err
	}
	var groups [][]store.CallRecord
	for _, c := range batch {
		if c.Status != store.CallPrepared || c.Turn == nestedTurn {
			continue
		}
		if c.Effect == tool.EffectReadOnly && len(groups) > 0 &&
			len(groups[len(groups)-1]) > 0 &&
			groups[len(groups)-1][0].Effect == tool.EffectReadOnly {
			groups[len(groups)-1] = append(groups[len(groups)-1], c)
			continue
		}
		groups = append(groups, []store.CallRecord{c})
	}
	return groups, nil
}

// executeOne dispatches a single call through mark → execute → save.
func (e *Engine) executeOne(ctx context.Context, scope, runID string, call store.CallRecord) error {
	// Mark dispatching and bump the attempt.
	var attempt int
	var taskID, principal string
	var def agent.Definition
	// transactRetry is safe: the callback only re-reads the run/call rows
	// and writes a CAS update (a call that already moved on is a no-op);
	// the outputs are reset per attempt so attempt==0 still means "not
	// dispatched" after a retried no-op.
	err := e.transactRetry(ctx, func() {
		attempt, taskID, principal, def = 0, "", "", agent.Definition{}
	}, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		taskID, principal = run.TaskID, run.Principal
		def = run.Definition
		c, err := tx.Calls().Get(ctx, scope, call.CallID)
		if err != nil {
			return err
		}
		if c.Status != store.CallPrepared {
			return nil // already moved on (e.g. denied concurrently)
		}
		c.Status = store.CallDispatching
		c.Attempt++
		attempt = c.Attempt
		c.UpdatedAt = e.now()
		if err := tx.Calls().Update(ctx, &c); err != nil {
			return err
		}
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: run.TaskID, RunID: run.ID,
			Type: schema.EventToolStarted,
			Data: eventData(toolData{CallID: c.CallID, Name: c.Name,
				Idx: c.Idx, Attempt: attempt}),
		})
		return nil
	})
	if err != nil {
		return err
	}
	if attempt == 0 {
		return nil // not dispatched
	}

	// Crash-simulation hook for tests (must precede execution so a
	// killed engine leaves the call dispatching).
	if e.cfg.testHooks != nil && e.cfg.testHooks.afterDispatching != nil {
		e.cfg.testHooks.afterDispatching(runID, call.CallID)
	}
	if ctx.Err() != nil || e.ctx.Err() != nil {
		return nil // leave dispatching; recovery decides
	}

	t, _ := e.toolFor(def, call.Name)
	var res *tool.Result
	var status, note string
	switch {
	case t == nil:
		res = errResult(fmt.Sprintf("unknown tool %q", call.Name))
		status = store.CallFailed
	default:
		spec := t.Spec()
		if verr := tool.Validate(spec, call.Input); verr != nil {
			res = errResult("invalid input: " + verr.Error())
			status = store.CallFailed
			break
		}
		res, status = e.runTool(WithPrincipal(ctx, principal), taskID, scope, def, t, call, attempt)
	}
	// js_eval parked on a nested approval: the call already moved to
	// awaiting_approval in the transaction that created the approval
	if _, ok := interpSuspended.LoadAndDelete(callStateKey(call.CallID, attempt)); ok {
		callState.Delete(callStateKey(call.CallID, attempt))
		return nil
	}

	// If the engine is shutting down, leave the call dispatching — the
	// next Open decides its fate. If only the run's work ctx ended
	// (Cancel), the tool returned: mark cancelled per the contract.
	select {
	case <-ctx.Done():
		if e.ctx.Err() == nil {
			e.saveCallResult(scope, runID, taskID, call.CallID, attempt,
				errResult("cancelled"), store.CallCancelled, "")
		}
		return nil
	default:
	}
	if e.ctx.Err() != nil {
		return nil
	}
	if hr := e.hooksFor(def); hr != nil && res != nil {
		var resText string
		for _, b := range res.Content {
			resText += b.Text
		}
		wd := e.cfg.Workdir
		if def.Workdir != "" {
			wd = def.Workdir
		}
		po := hr.Post(withCallID(ctx, call.CallID), call.Name, call.Input, runID, taskID,
			wd, resText, res.IsError)
		if po.Text != nil {
			replaceText(res, *po.Text)
		}
		if po.Append != "" {
			res.Content = append(res.Content, schema.Block{
				Type: schema.BlockText, Text: po.Append})
		}
		if po.IsError {
			res.IsError = true
		}
		for _, tr := range po.Traces {
			tr.CallID = call.CallID
			evType := schema.EventHookRan
			if tr.Err != "" {
				evType = schema.EventHookError
			}
			e.emitEvent(ctx, scope, taskID, runID, evType, eventData(tr))
		}
	}
	return e.saveCallResult(scope, runID, taskID, call.CallID, attempt, res, status, note)
}

// runTool executes the tool under its timeout, recovering panics into
// is_error results. Spec.Timeout == 0 selects the 120s default;
// tool.NoTimeout opts out (the tool manages its own bound, e.g. `task`
// waiting on a child run's budget).
func (e *Engine) runTool(ctx context.Context, taskID, scope string, def agent.Definition, t tool.Tool, call store.CallRecord, attempt int) (res *tool.Result, status string) {
	spec := t.Spec()
	if consolidatesOneUser(def) {
		ctx = context.WithValue(ctx, userMemoryOnlyKey{}, true)
	}
	tctx := ctx
	cancel := func() {}
	var timeout time.Duration
	switch {
	case spec.Timeout > 0:
		timeout = spec.Timeout
	case spec.Timeout == 0:
		timeout = 120 * time.Second
	case spec.Timeout < 0: // tool.NoTimeout — tool manages its own bound
	}
	if timeout > 0 {
		tctx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()

	emit := func(eventType string, data any) {
		// Events emitted by tools (e.g. plan.updated) are persisted in
		// their own transaction.
		_ = e.transact(context.Background(), func(tx store.Tx) error {
			e.appendEventTx(tx, &schema.Event{
				Scope: call.Scope, TaskID: taskID, RunID: call.RunID,
				Type: eventType, Data: eventData(data),
			})
			return nil
		})
		// fan out now: live views (tool.output) must not wait for the next state commit
		e.publishRunEvents(call.Scope, call.RunID)
	}
	// live progress (design 21 T5): provisional, rate- and size-limited
	var customMu sync.Mutex
	var customWin time.Time
	customN := 0
	custom := func(name string, value any) {
		b, err := json.Marshal(map[string]any{"call_id": call.CallID, "name": name, "value": value})
		if err != nil || len(b) > 16<<10 || name == "" || len(name) > 64 {
			return
		}
		customMu.Lock()
		if now := time.Now(); now.Sub(customWin) >= time.Second {
			customWin, customN = now, 0
		}
		customN++
		over := customN > 20
		customMu.Unlock()
		if over {
			return
		}
		e.publishEvent(&schema.Event{Scope: call.Scope, TaskID: taskID, RunID: call.RunID,
			Type: schema.EventCustom, Provisional: true, Data: b})
	}
	workdir, werr := e.runWorkdir(def)
	if werr != nil && def.Environment == "" {
		return errResult("workdir unavailable: " + werr.Error()), store.CallFailed
	}
	mode := def.Sandbox
	if mode == "" {
		mode = e.cfg.DefaultSandbox
	}
	remoteCall := def.Environment != "" && (e.cfg.Remote == nil || e.cfg.Remote.Handles(spec.Name))
	if lr, ok := t.(tool.LocalRouter); ok && remoteCall && lr.RunsLocally(call.Input) {
		remoteCall = false
	}
	if e.cfg.RequireSandbox && spec.Effect == tool.EffectExec && !remoteCall &&
		(mode == "" || mode == sandbox.ModeNone) {
		return errResult("capability_missing: unsandboxed execution is disabled on this server (sandbox " +
			strconv.Quote(string(mode)) + "); choose a sandbox or start the server with --exec-unsandboxed"), store.CallFailed
	}
	var sb *sandbox.Spec
	if mode != "" && mode != sandbox.ModeNone {
		sb = &sandbox.Spec{
			Mode:      mode,
			Workspace: workdir,
			// The state directory is denied even when it sits under the
			// workspace (it does by default).
			WritableRoots: e.cfg.SandboxRoots,
			Network:       def.SandboxNetwork,
			Impl:          e.cfg.Sandbox,
		}
		if e.cfg.StateDir != "" {
			sb.DenyWrite = []string{e.cfg.StateDir}
			// the state directory holds the server token: unreadable in the
			// sandbox too (shipped skills may be read and run)
			sb.DenyRead = []string{e.cfg.StateDir}
			sb.AllowRead = []string{filepath.Join(e.cfg.StateDir, "skills")}
		}
	}
	var hiddenPaths, hiddenReadable []string
	if e.cfg.StateDir != "" {
		hiddenPaths = []string{e.cfg.StateDir}
		hiddenReadable = []string{filepath.Join(e.cfg.StateDir, "skills")}
	}
	tc := tool.Call{
		HiddenPaths:    hiddenPaths,
		HiddenReadable: hiddenReadable,
		Scope:          scope,
		RunID:          call.RunID,
		TaskID:         taskID,
		Agent:          def.Name,
		Principal:      PrincipalOf(ctx),
		Sandbox:        sb,
		CallID:         call.CallID,
		AttemptID:      call.CallID + "/" + strconv.Itoa(attempt),
		IdempotencyKey: call.CallID,
		Input:          call.Input,
		Workdir:        workdir,
		Emit:           emit,
		Custom:         custom,
	}
	if e.procs != nil {
		tc.Procs = procStarter{mgr: e.procs, scope: scope, runID: call.RunID,
			taskID: taskID}
	}
	var r tool.Result
	var err error
	mws := e.middlewareFor(def)
	var st *State
	if (usesState(mws) || call.Name == interpName) && !remoteCall {
		st = e.loadState(ctx, scope, taskID, call.RunID)
		owner := toolOwner(mws, call.Name)
		if call.Name == interpName {
			owner = interpName // js_eval's persistent `state`
		}
		tc.State = st.scopedTo(owner)
	}
	func() {
		// the state writes of the wrappers and the tool commit with the
		// call's result (saveCallResult)
		defer func() {
			if ws := st.takePending(); len(ws) > 0 {
				callState.Store(callStateKey(call.CallID, attempt), ws)
			}
		}()
		defer func() {
			if p := recover(); p != nil {
				res = errResult(fmt.Sprintf("tool %s panicked: %v", call.Name, p))
				status = store.CallFailed
				err = nil
			}
		}()
		exec := func(ctx context.Context) (tool.Result, error) { return t.Execute(ctx, tc) }
		if remoteCall {
			// Remote environment: the device executes in its own
			// workspace/sandbox; policy and approval already ran here.
			if e.cfg.Remote == nil {
				r = tool.TextResult("capability_missing: no remote executor configured for environment "+def.Environment, true)
				return
			}
			tc.Workdir, tc.Sandbox, tc.Procs = "", nil, nil
			exec = func(ctx context.Context) (tool.Result, error) {
				return e.cfg.Remote.Execute(ctx, scope, def.Environment, spec, tc)
			}
		}
		if hasHook(mws, "wrap_tool_call") {
			var notes []MiddlewareNote
			mc := &ToolCall{Scope: scope, TaskID: taskID, RunID: call.RunID, CallID: call.CallID, Spec: spec,
				Input: call.Input, Attempt: attempt, Prior: e.callCounts(ctx, scope, taskID, call.RunID, call.CallID), notes: &notes, State: st}
			r, err = wrapTool(mws, mc, exec)(tctx)
			e.recordMiddlewareNotes(scope, taskID, call.RunID, notes)
			return
		}
		r, err = exec(tctx)
	}()
	if res != nil {
		return res, status
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return errResult(fmt.Sprintf("tool timed out after %s", timeout)), store.CallFailed
		}
		return errResult(err.Error()), store.CallFailed
	}
	if call.Note == noteEditedByReviewer && call.Name != askUserName { // an answer is not an edit
		// the model proposed other arguments: say what actually ran
		r.Content = append([]schema.Block{{Type: schema.BlockText,
			Text: "[the reviewer edited the arguments before approving; this call ran with: " + truncStr(string(call.Input), 2000) + "]\n"}}, r.Content...)
	}
	res = &r
	if r.IsError {
		return res, store.CallFailed
	}
	return res, store.CallSucceeded
}

// saveCallResult persists a call outcome and emits tool.completed.
// Oversized text blocks are offloaded to the blob store BEFORE the
// transaction; their refs register inside it.
func (e *Engine) saveCallResult(scope, runID, taskID, callID string, attempt int, res *tool.Result, status, note string) error {
	refs := e.offloadResult(context.Background(), res)
	if res != nil && e.cfg.Blobs != nil {
		// large media (a PDF read_file returned) leave the call record too;
		// the tool_result message carries the ref and is restored on read
		res.Content = e.offloadBlocks(context.Background(), res.Content)
	}
	var stateWrites []StateWrite
	if v, ok := callState.LoadAndDelete(callStateKey(callID, attempt)); ok {
		stateWrites = v.([]StateWrite)
	}
	// transactRetry is safe: blob refs register inside the rolled-back
	// transaction (idempotent by content hash), SaveResult is idempotent
	// on a duplicate attempt (dup → nil), and the usage fold re-reads the
	// run row inside each attempt. No captured state is mutated.
	return e.transactRetry(context.Background(), func() {}, func(tx store.Tx) error {
		for _, ref := range refs {
			if err := tx.BlobRefs().Register(context.Background(),
				scope, runID, ref); err != nil {
				return err
			}
		}
		dup, err := tx.Calls().SaveResult(context.Background(), scope, callID,
			attempt, res, status, note)
		if err != nil {
			return err
		}
		if dup {
			return nil // attempt already consumed (T08)
		}
		e.appendStateTx(tx, scope, taskID, runID, stateWrites)
		// Fold tool-reported usage (e.g. a `task` child's accumulated
		// usage) into the run so budgets cover the run tree. Concurrent
		// sibling calls each fold — under READ COMMITTED a CAS loser
		// simply re-reads the latest committed version and retries.
		if res != nil && res.Usage != nil {
			folded := false
			for i := 0; i < 4 && !folded; i++ {
				run, rerr := tx.Runs().Get(context.Background(), scope, runID)
				if rerr != nil {
					return rerr
				}
				run.Usage.InputTokens += res.Usage.InputTokens
				run.Usage.OutputTokens += res.Usage.OutputTokens
				run.Usage.CacheReadTokens += res.Usage.CacheReadTokens
				run.Usage.CacheWriteTokens += res.Usage.CacheWriteTokens
				run.Usage.ReasoningTokens += res.Usage.ReasoningTokens
				run.Usage.Known = run.Usage.Known && res.Usage.Known
				run.UpdatedAt = e.now()
				uerr := tx.Runs().Update(context.Background(), &run, run.Version)
				switch {
				case uerr == nil:
					folded = true
				case schema.CodeOf(uerr) == schema.CodeStateConflict:
					continue // concurrent sibling fold; re-read and retry
				default:
					return uerr
				}
			}
			if !folded {
				return schema.Errorf(schema.CodeStateConflict,
					"folding usage: version keeps moving")
			}
		}
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: taskID, RunID: runID,
			Type: schema.EventToolCompleted,
			Data: eventData(toolData{CallID: callID, Attempt: attempt,
				IsError: res != nil && res.IsError, Note: note}),
		})
		return nil
	})
}

// A model turn is three kernel nodes (kernelloop.go): prepareTurn builds
// the request and runs before_model, callTurn performs the model call
// (fallbacks, retries, after_model send-backs, prepare_tool_call, pre
// hooks), commitTurn commits the decision transaction. The values between
// them stay in process.

// turnPrep is prepareTurn's outcome: the request ready to be sent.
type turnPrep struct {
	scope, runID string
	version      int64
	run          store.RunRecord
	active       []store.MessageRecord
	m            model.Model
	est          int64
	mws          []Middleware
	toolNames    map[string]bool
	chainInfo    ChainInfo
	req          *model.Request
	mcall        *ModelCall
	resumed      bool // rebuilt by resumedPrep: only commitTurn's fields are set
}

// turnReply is callTurn's outcome: the reply to commit. It is the "model"
// node's checkpointed output (JSON), so a worker that dies before the
// commit resumes with it instead of calling the model again.
type turnReply struct {
	Msg           *schema.Message    `json:"msg"`
	ManifestModel string             `json:"manifest_model"` // provider/model the manifest names
	UsedModelName string             `json:"used_model"`
	CallStart     time.Time          `json:"call_start"`
	FbFrom        string             `json:"fallback_from,omitempty"`
	FbReason      string             `json:"fallback_reason,omitempty"`
	StateWrites   []StateWrite       `json:"state_writes,omitempty"`
	Offered       map[string]bool    `json:"offered,omitempty"`
	HookVerdicts  []hooks.PreOutcome `json:"hook_verdicts,omitempty"`
	HookTraces    []hooks.Trace      `json:"hook_traces,omitempty"`
	// the context the reply answers: a resumed commit applies it only
	// while the run is still at this turn and context
	Turn         int   `json:"turn"`
	ContextStart int64 `json:"context_start"`
	FirstSeq     int64 `json:"first_seq"`
	LastSeq      int64 `json:"last_seq"`
	MsgCount     int   `json:"msg_count"`
	Est          int64 `json:"est"`
}

// prepareTurn reads the run, compacts the context when needed and builds
// the turn's request through before_model. A nil prep ends the turn:
// exit reports whether the worker should leave (else back to boundary).
func (e *Engine) prepareTurn(ctx context.Context, scope, runID string, version int64, activity *time.Time) (*turnPrep, bool) {
	var run store.RunRecord
	var msgs []store.MessageRecord
	if err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		run, err = tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		msgs, err = e.msgs(tx).List(ctx, scope, runID)
		return err
	}); err != nil {
		e.log.Error("modelTurn read", "run", runID, "err", err)
		if e.ctx.Err() == nil && ctx.Err() == nil {
			e.failRun(scope, runID, err)
		}
		return nil, true
	}

	m, err := e.resolveModel(run.Definition.Model)
	if err != nil {
		e.failRun(scope, runID, err)
		return nil, true
	}

	// The model sees only the active context (seq >= context_start_seq).
	var active []store.MessageRecord
	for _, mr := range msgs {
		if mr.Seq >= run.ContextStartSeq {
			active = append(active, mr)
		}
	}
	// Context compaction happens only at the model-turn boundary: the
	// batch is resolved and steers applied by boundary().
	est := e.estimateContext(ctx, scope, runID, active)
	if compactionNeeded(est, int64(run.Definition.MaxOutputTokens),
		int64(m.Capabilities().MaxContext)) {
		// compacted (false): the next boundary re-reads context
		return nil, e.compactNow(ctx, scope, runID, version, run, active, m, est, activity)
	}

	mws, suppressed := e.chainFor(run.Definition)
	toolNames := map[string]bool{}
	for _, n := range run.Definition.Tools {
		toolNames[n] = true
		if n == "task" {
			toolNames["task_output"] = true
		}
	}
	if len(run.Definition.Handoffs) > 0 {
		toolNames[handoffName] = true // design 22 F4
	}
	// tools of a kernel capability removed with Without are neither
	// offered nor callable
	for n := range suppressed {
		delete(toolNames, n)
	}
	var defs []model.ToolDef
	for _, d := range e.tools.Defs() {
		if !toolNames[d.Name] {
			continue
		}
		// Plan mode denies everything that is not read-only: do not offer
		// those tools at all, so the model plans instead of retrying them.
		if run.Definition.Policy.Mode == policy.ModePlan {
			if t, ok := e.tools.Get(d.Name); ok && t.Spec().Effect != tool.EffectReadOnly {
				continue
			}
		}
		defs = append(defs, d)
	}
	var chainInfo ChainInfo
	if run.Turn == 0 && len(mws) > 0 {
		chainInfo = DescribeChain(mws)
		e.logLint(chainInfo.Warnings)
	}
	defs = append(defs, middlewareToolDefs(mws, run.Definition.Policy.Mode == policy.ModePlan, toolNames)...)
	// Structured output: offer the synthetic final-answer tool whose
	// input schema is the declared output schema.
	// (ProviderStrategy instead when the model constrains replies to a
	// schema natively and the agent offers no other tool: the JSON text
	// reply is accepted as the answer — see the text-only end below.)
	var respFmt *model.ResponseFormat
	if o := run.Definition.Output; o != nil {
		if len(defs) == 0 && m.Capabilities().StructuredOutput {
			respFmt = &model.ResponseFormat{Name: o.Name, Schema: o.Schema}
		} else {
			defs = append(defs, model.ToolDef{
				Name:        o.Name,
				Description: firstNonEmpty(o.Description, "Call this exactly once with your final answer when you are done."),
				InputSchema: o.Schema,
			})
		}
	}
	req := &model.Request{
		System:          e.systemPrompt(run),
		Tools:           defs,
		MaxOutputTokens: run.Definition.MaxOutputTokens,
		Temperature:     run.Definition.Temperature,
		TopP:            run.Definition.TopP,
		Stop:            run.Definition.Stop,
		Thinking:        run.Definition.Thinking,
		ResponseFormat:  respFmt,
	}
	applyProfiles(e.cfg.ModelProfiles, m, req)
	if len(defs) == 0 {
		// A definition listing no tools must not offer any; some
		// models emit tool calls regardless unless told "none".
		req.ToolChoice = "none"
	}
	for _, mr := range active {
		req.Messages = append(req.Messages, mr.Message)
	}
	// Stall signals: request-only nudges; the stored records stay
	// untouched. Both are deterministic in history so recovery replays
	// the same request.
	markRepeatedToolResults(req.Messages)
	appendBudgetNudge(req.Messages, run.Definition.Budget.MaxTurns, run.Turn)
	// Structured output: when the last active message is an assistant
	// turn that ended on text only, the model gets the request-only
	// nudge to call the final-answer tool. Derived from history so a
	// restart replays the identical request; once the model answers
	// with a tool_use or a user/tool_result lands, no nudge is sent.
	if o := run.Definition.Output; o != nil {
		if n := len(req.Messages); n > 0 {
			last := req.Messages[n-1]
			needsNudge := last.Role == schema.RoleAssistant
			if needsNudge {
				for _, bl := range last.Content {
					if bl.Type == schema.BlockToolUse {
						needsNudge = false
						break
					}
				}
			}
			if needsNudge {
				req.Messages = append(req.Messages, schema.Message{
					Role: schema.RoleUser,
					Content: []schema.Block{{Type: schema.BlockText,
						Text: "[threads3] Call " + o.Name + " with your final answer."}},
					CreatedAt: e.now(),
				})
			}
		}
	}

	// Middleware: preparers edit this request (never persisted); wrappers
	// nest around the whole fallback/retry chain below.
	mcall := &ModelCall{Scope: scope, TaskID: run.TaskID, RunID: runID, Turn: run.Turn + 1, Definition: run.Definition, Model: m, Capabilities: m.Capabilities(), Request: req}
	if len(mws) > 0 {
		if usesState(mws) {
			mcall.State = e.loadState(ctx, scope, run.TaskID, runID)
		}
		mcall.history = make([]HistoryMessage, len(active))
		for i, mr := range active {
			mcall.history[i] = HistoryMessage{Seq: mr.Seq, Message: mr.Message}
		}
		mcall.registry = func() []tool.Spec {
			all := e.tools.All()
			specs := make([]tool.Spec, len(all))
			for i, t := range all {
				specs[i] = t.Spec()
			}
			return specs
		}
		e.beforeModel(ctx, mws, mcall, run.Turn == 0)
		req = mcall.Request
		// A proposed history edit commits now; the turn is then prepared
		// again on the new context.
		if mcall.edit != nil && mcall.failed == nil && mcall.finish == nil && mcall.calls == nil {
			if exit, applied := e.applyHistoryEdit(ctx, scope, runID, version, run, active, mws, mcall, activity); exit || applied {
				return nil, exit
			}
		}
	}
	return &turnPrep{scope: scope, runID: runID, version: version, run: run, active: active, m: m, est: est,
		mws: mws, toolNames: toolNames, chainInfo: chainInfo, req: req, mcall: mcall}, false
}

// callTurn sends the prepared request through the candidate chain and
// the middleware around it, then rewrites proposed calls
// (prepare_tool_call) and collects the pre-hook verdicts. A nil reply
// means the run was finalized (failed/cancelled) or the engine is closing.
func (e *Engine) callTurn(ctx context.Context, p *turnPrep) *turnReply {
	scope, runID, run, m, est, mws, mcall, req, toolNames := p.scope, p.runID, p.run, p.m, p.est, p.mws, p.mcall, p.req, p.toolNames

	// The primary plus its fallback chain, in order. A candidate is tried
	// when the previous call failed retryably after its own retry policy
	// ran out — and only before any content streamed (a mid-stream error
	// surfaces as it does without fallbacks). Capability gaps skip the
	// candidate with the reason recorded.
	type candidate struct {
		name string
		m    model.Model
		skip string
	}
	names := append([]string{run.Definition.Model}, run.Definition.FallbackModels...)
	// A middleware routed the call (ModelCall.UseModel): the routed model
	// leads, the definition's chain stays behind it as fallbacks.
	if u := mcall.useModel; u != "" && u != run.Definition.Model && mcall.failed == nil && mcall.finish == nil && mcall.calls == nil {
		if rm, rerr := e.resolveModel(u); rerr != nil {
			mcall.notes = append(mcall.notes, MiddlewareNote{Middleware: "engine", Hook: "before_model", Note: "UseModel ignored: " + rerr.Error(), Decision: DecisionError})
		} else {
			mcall.Model, mcall.Capabilities = rm, rm.Capabilities()
			routed := []string{u}
			for _, n := range names {
				if n != u {
					routed = append(routed, n)
				}
			}
			names = routed
		}
	}
	var cands []candidate
	for _, n := range names {
		// the primary was already resolved above (m); re-resolving would
		// race concurrent SetModel/RemoveModel and could spuriously mark
		// the only candidate skipped.
		cm := m
		var rerr error
		if n != run.Definition.Model {
			cm, rerr = e.resolveModel(n)
		}
		if rerr != nil {
			cands = append(cands, candidate{name: n, skip: rerr.Error()})
			continue
		}
		var skip string
		if n != run.Definition.Model {
			// capability gaps only rule out other candidates; the
			// definition's primary is offered the request as before.
			skip = capabilityGap(cm, req, est)
		}
		cands = append(cands, candidate{name: n, m: cm, skip: skip})
	}

	var msg *schema.Message
	var streamErr error
	streamed := false
	used := m
	usedName := run.Definition.Model
	var fbFrom, fbReason string
	var lastFailed string
	callStart := e.now()
	ioCtx, capt := e.modelIOCapture(ctx, run.Definition)
	laterCandidate := func(i int) bool {
		for _, c := range cands[i+1:] {
			if c.skip == "" {
				return true
			}
		}
		return false
	}
	chain := func(cctx context.Context, rq *model.Request) (*schema.Message, error) {
		msg, streamErr, fbFrom = nil, nil, ""
		for i, c := range cands {
			if c.skip != "" {
				lastFailed = c.name
				fbReason = c.skip
				continue
			}
			if i > 0 {
				e.recordEvent(&schema.Event{
					Scope: scope, TaskID: run.TaskID, RunID: runID,
					Type: schema.EventModelFallback,
					Data: eventData(struct {
						From   string `json:"from"`
						To     string `json:"to"`
						Reason string `json:"reason"`
					}{lastFailed, c.name, fbReason}),
				})
			}
			var got *schema.Message
			callErr := model.Retry(cctx, e.retryCfg, func(ctx context.Context) error {
				st, err := c.m.Stream(ctx, rq)
				if err != nil {
					return err
				}
				got, err = model.Collect(st, func(ev model.StreamEvent) {
					streamed = true
					e.publishEvent(&schema.Event{
						Scope: scope, TaskID: run.TaskID, RunID: runID,
						Type: schema.EventMessageDelta, Provisional: true,
						Data: eventData(ev),
					})
				})
				return err
			})
			if callErr == nil {
				streamErr = nil
				msg, used, usedName = got, c.m, c.name
				if i > 0 {
					fbFrom = names[0]
					// fbReason stays the last failure text.
				}
				if got != nil && got.StopReason == schema.StopRefusal && laterCandidate(i) {
					// a refusal tries the next model (its streamed deltas
					// were provisional; the persisted reply is the next one)
					lastFailed, fbReason = c.name, "model refused"
					continue
				}
				break
			}
			if streamed || !fallbackable(callErr) {
				streamErr = callErr
				break
			}
			lastFailed = c.name
			fbReason = callErr.Error()
			streamErr = callErr
		}
		if msg != nil && msg.StopReason == schema.StopRefusal && run.Definition.OnRefusal == "fail" {
			msg, streamErr = nil, refusalErr(msg)
		}
		return msg, streamErr
	}
	if mcall.failed != nil {
		// a fail-closed before_* hook failed: the run fails without a call
		streamErr = mcall.failed // its state writes die with the turn
		e.recordMiddlewareNotes(scope, run.TaskID, runID, mcall.notes)
		e.recordMiddlewareTiming(mcall)
	} else if mcall.finish != nil {
		// a middleware ended the run: its answer stands in for the model's
		msg = &schema.Message{ID: id.New("msg"), Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: *mcall.finish}}, CreatedAt: e.now(), Usage: &schema.Usage{Known: true}}
		e.recordMiddlewareNotes(scope, run.TaskID, runID, mcall.notes)
		e.recordMiddlewareTiming(mcall)
	} else if mcall.calls != nil {
		// a middleware proposed tool calls instead of the model call
		// (jump_to "tools"): persisted like a model reply proposing them,
		// so prepare_tool_call, guards, policy and approval all apply
		msg = plannedReply(mcall.calls, e.now())
		e.recordMiddlewareNotes(scope, run.TaskID, runID, mcall.notes)
		e.recordMiddlewareTiming(mcall)
	} else if len(mws) > 0 {
		// after_model may send the reply back (jump_to "model"): the
		// rejected reply is dropped (never persisted) and the model is asked
		// again with the feedback appended to this request only.
		for attempt := 0; ; attempt++ {
			var got *schema.Message
			got, streamErr = wrapModel(mws, mcall, chain)(ioCtx, req)
			if streamErr != nil {
				break
			}
			msg = got
			if msg == nil {
				streamErr = schema.Errorf(schema.CodeInvalidOutput, "model returned no message")
				break
			}
			mcall.retry = nil
			e.afterModel(ctx, mws, mcall, msg)
			if mcall.failed != nil {
				msg, streamErr = nil, mcall.failed // never persisted
				break
			}
			if mcall.retry == nil || attempt >= maxModelRetries || hasToolUse(msg) {
				break // a reply proposing tool calls is never re-asked (its calls need results)
			}
			req = mcall.Request
			req.Messages = append(append([]schema.Message(nil), req.Messages...), *msg, schema.Message{
				Role: schema.RoleUser, CreatedAt: e.now(),
				Content: []schema.Block{{Type: schema.BlockText, Text: "[threads3] Your previous reply was rejected: " + *mcall.retry + " Write the reply again."}},
			})
			mcall.Request = req
		}
		e.recordMiddlewareNotes(scope, run.TaskID, runID, mcall.notes)
		e.recordMiddlewareTiming(mcall)
	} else {
		_, _ = chain(ioCtx, req)
	}
	if msg != nil && usedName != run.Definition.Model {
		m = used
	}
	usedModelName := used.Info().Provider + "/" + used.Info().Model
	e.saveModelIO(scope, run.TaskID, runID, "turn", "", usedModelName, capt)
	if streamErr != nil {
		switch {
		case e.ctx.Err() != nil:
			// Engine closing: leave the run as-is; recovery re-queues
			// it on the next Open. Close must not mark runs cancelled.
			return nil
		case run.CancelRequested || ctx.Err() != nil:
			e.cancelRun(scope, runID)
		default:
			e.failRun(scope, runID, streamErr)
		}
		return nil
	}
	if msg == nil {
		e.failRun(scope, runID,
			schema.Errorf(schema.CodeInvalidOutput, "model returned no message"))
		return nil
	}
	// prepare_tool_call rewrites proposed inputs before the reply is
	// persisted and before hooks, policy and approval decide on them.
	if hasHook(mws, "prepare_tool_call") && hasToolUse(msg) {
		if err := e.prepareToolCalls(ctx, mws, scope, run.TaskID, runID, msg, mcall.State); err != nil {
			e.failRun(scope, runID, err)
			return nil
		}
	}
	// the turn's middleware state writes commit with its decision below
	stateWrites := mcall.State.takePending()

	// Callable tools: the ones offered in this request plus the ones the
	// definition grants (a granted tool hidden this turn — plan mode, tool
	// selection — still gets its policy verdict; an unregistered one its
	// unknown-tool result). Any other registered tool is not callable.
	offered := make(map[string]bool, len(req.Tools)+len(toolNames))
	for _, d := range req.Tools {
		offered[d.Name] = true
	}
	for n := range toolNames {
		offered[n] = true
	}

	// Pre-hooks run OUTSIDE the decision tx — their verdicts are captured
	// here and reused across tx retries (a persisted call is never
	// re-hooked; recovery re-dispatches without re-running hooks).
	var hookVerdicts []hooks.PreOutcome
	var hookTraces []hooks.Trace
	if hr := e.hooksFor(run.Definition); hr != nil {
		wd := e.cfg.Workdir
		if run.Definition.Workdir != "" {
			wd = run.Definition.Workdir
		}
		for i, b := range msg.Content {
			if b.Type != schema.BlockToolUse {
				continue
			}
			o := hr.Pre(withCallID(ctx, b.ToolCallID), b.ToolName, b.Input, runID, run.TaskID, wd)
			hookVerdicts = append(hookVerdicts, o)
			_ = i
			for _, tr := range o.Traces {
				tr.CallID = b.ToolCallID
				hookTraces = append(hookTraces, tr)
			}
		}
	}
	info := m.Info()
	active := p.active
	return &turnReply{Msg: msg, ManifestModel: info.Provider + "/" + info.Model, UsedModelName: usedModelName,
		CallStart: callStart, FbFrom: fbFrom, FbReason: fbReason,
		StateWrites: stateWrites, Offered: offered, HookVerdicts: hookVerdicts, HookTraces: hookTraces,
		Turn: run.Turn, ContextStart: run.ContextStartSeq, FirstSeq: active[0].Seq, LastSeq: active[len(active)-1].Seq,
		MsgCount: len(active), Est: est}
}

// resumedPrep rebuilds what commitTurn needs of a turn whose reply was
// checkpointed by a previous worker (the prep itself was in process).
func (e *Engine) resumedPrep(ctx context.Context, scope, runID string, version int64) (*turnPrep, error) {
	var run store.RunRecord
	if err := e.readTx(ctx, func(tx store.Tx) (err error) {
		run, err = tx.Runs().Get(ctx, scope, runID)
		return err
	}); err != nil {
		return nil, err
	}
	p := &turnPrep{scope: scope, runID: runID, version: version, run: run, resumed: true}
	p.mws, _ = e.chainFor(run.Definition)
	if run.Turn == 0 && len(p.mws) > 0 {
		p.chainInfo = DescribeChain(p.mws)
	}
	return p, nil
}

// commitTurn is the decision commit (§3.6 step 5): the reply, its calls'
// policy verdicts and the run's next state in one transaction. It returns
// true when the worker should exit.
func (e *Engine) commitTurn(ctx context.Context, p *turnPrep, r *turnReply, activity *time.Time) bool {
	scope, runID, version, run, mws, chainInfo := p.scope, p.runID, p.version, p.run, p.mws, p.chainInfo
	msg, usedModelName, callStart, fbFrom, fbReason := r.Msg, r.UsedModelName, r.CallStart, r.FbFrom, r.FbReason
	stateWrites, offered, hookVerdicts, hookTraces := r.StateWrites, r.Offered, r.HookVerdicts, r.HookTraces
	var outcome workerStep
	var fx finalizeEffects
	// transactRetry preserves errDiscard semantics: every attempt re-reads
	// the run and discards whenever the stored version/owner epoch moved
	// on (steer, cancel, or a newer commit), so a genuinely newer parent
	// state never silently recommits this stale model result — retries
	// only win CAS races on OTHER rows, e.g. a child run inside
	// finalizeTx. All writes are transactional; outcome/fx reset.
	err := e.transactRetry(ctx, func() {
		outcome, fx = stepExit, finalizeEffects{}
	}, func(tx store.Tx) error {
		cur, err := tx.Runs().Get(ctx, scope, runID)
		if err != nil {
			return err
		}
		if p.resumed {
			// The run was re-claimed since the reply was recorded (its
			// version moved on): commit only while the run still stands
			// at the context the reply answers.
			next, err := e.msgs(tx).NextSeq(ctx, scope, runID)
			if err != nil {
				return err
			}
			if cur.OwnerEpoch != e.epoch || cur.Status != store.RunRunning || cur.Turn != r.Turn ||
				cur.ContextStartSeq != r.ContextStart || next != r.LastSeq+1 {
				return errDiscard
			}
			version = cur.Version
		} else if cur.Version != version || cur.OwnerEpoch != e.epoch {
			return errDiscard
		}
		e.accActive(&cur, activity)
		if cur.CancelRequested {
			outcome = stepExit
			return e.finalizeTx(ctx, tx, &cur, store.RunCancelled, "", nil, &fx)
		}
		if pend, err := tx.Inputs().AcceptedSteer(ctx, scope, runID); err != nil {
			return err
		} else if len(pend) > 0 {
			return errDiscard // T46: new input arrived; redo the turn
		}

		// Normalize tool_use ids before persisting: tool_calls.call_id
		// is globally unique, and a provider may emit empty, malformed
		// or reused ids. Replacement happens on the message itself so
		// tool_result pairing, history replay to adapters, events,
		// approvals and the UI all see the one id. (message.delta
		// events already streamed may still carry the provider id —
		// that is expected.)
		if err := e.normalizeToolUseIDs(ctx, tx, msg); err != nil {
			return err
		}

		// Append the assistant message.
		seq, err := e.msgs(tx).NextSeq(ctx, scope, runID)
		if err != nil {
			return err
		}
		if err := e.msgs(tx).Append(ctx, &store.MessageRecord{
			RunID: runID, Seq: seq, Message: *msg,
		}); err != nil {
			return err
		}
		e.appendStateTx(tx, scope, cur.TaskID, runID, stateWrites)
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: cur.TaskID, RunID: runID,
			Type: schema.EventMessageCompleted,
			Data: eventData(messageData{MessageID: msg.ID, Seq: seq,
				StopReason:     msg.StopReason,
				Model:          usedModelName,
				StartedAt:      callStart.UTC().Format(time.RFC3339Nano),
				DurationMS:     e.now().Sub(callStart).Milliseconds(),
				Usage:          msg.Usage,
				FallbackFrom:   fbFrom,
				FallbackReason: fbReason}),
		})

		// Fold usage into the run; Known is sticky-false once any call
		// reports unknown (or missing) usage.
		if msg.Usage != nil {
			cur.Usage.InputTokens += msg.Usage.InputTokens
			cur.Usage.OutputTokens += msg.Usage.OutputTokens
			cur.Usage.CacheReadTokens += msg.Usage.CacheReadTokens
			cur.Usage.CacheWriteTokens += msg.Usage.CacheWriteTokens
			cur.Usage.ReasoningTokens += msg.Usage.ReasoningTokens
		}
		cur.Usage.Known = cur.Usage.Known && msg.Usage != nil && msg.Usage.Known
		if !cur.Usage.Known && e.markUsageUnknown(runID) {
			// Token budgets cannot be checked while usage is unknown;
			// surface that once per run instead of treating it as zero.
			e.appendEventTx(tx, &schema.Event{
				Scope: scope, TaskID: cur.TaskID, RunID: runID,
				Type: schema.EventBudgetUpdated,
				Data: eventData(struct {
					UsageUnknown bool `json:"usage_unknown"`
				}{true}),
			})
		}
		cur.Turn++
		turn := cur.Turn
		if turn == 1 && len(mws) > 0 {
			// committed with the first turn: exactly once per run
			e.appendEventTx(tx, &schema.Event{Scope: scope, TaskID: cur.TaskID, RunID: runID,
				Type: schema.EventMiddlewareChain, Data: eventData(chainInfo)})
		}

		// Record the context manifest for this model call.
		if err := tx.Manifests().Insert(ctx, &store.ManifestRecord{
			Scope: scope, RunID: runID, Turn: turn, Kind: "model",
			Model:             r.ManifestModel,
			ContextStartSeq:   r.FirstSeq,
			LastSeq:           r.LastSeq,
			MessageCount:      r.MsgCount,
			EstTokens:         r.Est,
			ActualInputTokens: actualInput(msg.Usage),
			StrategyVersion:   compactStrategyVersion,
			CreatedAt:         e.now(),
		}); err != nil {
			return err
		}

		// Policy decision per tool_use block.
		var ask bool
		idx := 0
		var lastText strings.Builder
		outName := ""
		if run.Definition.Output != nil {
			outName = run.Definition.Output.Name
		}
		var outFinal json.RawMessage // canonical JSON of a valid final answer
		finalSeen := false
		mutatedPaths := map[string]bool{}
		for _, b := range msg.Content {
			if b.Type == schema.BlockText {
				lastText.WriteString(b.Text)
			}
			if b.Type != schema.BlockToolUse {
				continue
			}
			if finalSeen {
				// a valid final answer already ended the run — record
				// any further tool calls in the message as skipped.
				_, _, err := e.proposeCallTx(ctx, tx, &run,
					b.ToolCallID, b.ToolName, b.Input, turn, idx, hooks.PreOutcome{})
				if err == nil {
					skipCallTx(ctx, tx, &run, b.ToolCallID, "final answer already provided")
				}
				idx++
				continue
			}
			if outName != "" && b.ToolName == outName {
				// synthetic final-answer tool: bypass policy/hooks; a
				// valid call ends the run, an invalid one gets a tool
				// error the model can retry against.
				if verr := validateOutput(run.Definition.Output, b.Input); verr != nil {
					resultToolErrorTx(ctx, tx, &run, b, verr, turn)
					idx++
					continue
				}
				outFinal = canonJSON(b.Input)
				finalSeen = true
				idx++
				continue
			}
			if !offered[b.ToolName] {
				// a registered tool is not callable just because the
				// model names it
				if err := e.unofferedCallTx(ctx, tx, &run, b, turn, idx); err != nil {
					return err
				}
				idx++
				continue
			}
			var hk hooks.PreOutcome
			if idx < len(hookVerdicts) {
				hk = hookVerdicts[idx]
			}
			if p := fileMutationPath(b.ToolName, b.Input); p != "" {
				if mutatedPaths[p] && hk.Decision != hooks.DecDeny {
					hk = hooks.PreOutcome{
						Decision: hooks.DecDeny,
						Reason:   fmt.Sprintf("parallel file mutations to the same path (%s) in one turn are not allowed; wait for the first edit to complete, then make the next change", p),
					}
				}
				mutatedPaths[p] = true
			}
			call, callAsk, err := e.proposeCallTx(ctx, tx, &run,
				b.ToolCallID, b.ToolName, b.Input, turn, idx, hk)
			if err != nil {
				return err
			}
			_ = call
			if callAsk {
				ask = true
			}
			idx++
		}

		for _, tr := range hookTraces {
			evType := schema.EventHookRan
			if tr.Err != "" {
				evType = schema.EventHookError
			}
			e.appendEventTx(tx, &schema.Event{
				Scope: scope, TaskID: cur.TaskID, RunID: runID,
				Type: evType, Data: eventData(tr)})
		}
		cur.UpdatedAt = e.now()
		switch {
		case ask:
			e.setStatusTx(tx, &cur, store.RunWaiting, store.WaitApproval, "")
			outcome = stepExit
			return tx.Runs().Update(ctx, &cur, version)
		case finalSeen:
			// A valid final-answer call ends the run with the JSON as
			// both Result (compact) and Output.
			run.Output = outFinal
			cur.Output = outFinal
			outcome = stepExit
			return e.finalizeTx(ctx, tx, &cur, store.RunSucceeded,
				string(outFinal), nil, &fx)
		case idx == 0 && outName != "" && jsonAnswerValid(run.Definition.Output, lastText.String()) != nil:
			// the reply itself is a valid JSON answer (ProviderStrategy, or
			// a model that answered in text): no nudge turn needed
			outFinal = jsonAnswerValid(run.Definition.Output, lastText.String())
			run.Output = outFinal
			cur.Output = outFinal
			outcome = stepExit
			return e.finalizeTx(ctx, tx, &cur, store.RunSucceeded,
				string(outFinal), nil, &fx)
		case idx == 0 && outName != "":
			// A structured-output run that ended on text without the
			// final-answer call gets exactly one nudge turn; a second
			// text-only end fails output_invalid with the text kept.
			// "Already nudged" is a persisted fact (the output.nudged
			// event) so a rolled-back tx doesn't count and recovery
			// replays the same decision.
			evs, _ := tx.Events().List(ctx, store.EventQuery{Scope: scope, RunID: runID})
			already := false
			for _, ev := range evs {
				if ev.Type == schema.EventOutputNudged {
					already = true
					break
				}
			}
			if already {
				outcome = stepExit
				return e.finalizeTx(ctx, tx, &cur, store.RunFailed,
					lastText.String(),
					&store.ErrorInfo{Code: schema.CodeOutputInvalid,
						Message: "model ended without calling the final-answer tool"}, &fx)
			}
			// request-only nudge — only this event is persisted; the
			// next turn's request text is derived, never stored.
			e.appendEventTx(tx, &schema.Event{
				Scope: scope, TaskID: cur.TaskID, RunID: runID,
				Type: schema.EventOutputNudged, Data: eventData(struct {
					Tool string `json:"tool"`
				}{outName})})
			if h := e.cfg.testHooks; h != nil && h.afterOutputNudge != nil {
				if err := h.afterOutputNudge(); err != nil {
					return err
				}
			}
			cur.UpdatedAt = e.now()
			outcome = stepLoop
			return tx.Runs().Update(ctx, &cur, version)
		case idx == 0:
			// No tool calls.
			if msg.StopReason == schema.StopMaxTokens {
				outcome = stepExit
				return e.finalizeTx(ctx, tx, &cur, store.RunFailed, "",
					&store.ErrorInfo{Code: schema.CodeInvalidOutput,
						Message: "max_tokens without tool_use"}, &fx)
			}
			// background sub-agents still running: wait for them instead of
			// finishing (which would cancel them) — bgwait.go
			if n, err := activeChildrenTx(ctx, tx, scope, runID); err != nil {
				return err
			} else if n > 0 {
				e.setStatusTx(tx, &cur, store.RunWaiting, store.WaitSubagents, fmt.Sprintf("%d background sub-agent(s) running", n))
				outcome = stepExit
				return tx.Runs().Update(ctx, &cur, version)
			}
			outcome = stepExit
			return e.finalizeTx(ctx, tx, &cur, store.RunSucceeded,
				lastText.String(), nil, &fx)
		default:
			outcome = stepLoop
			return tx.Runs().Update(ctx, &cur, version)
		}
	})
	switch {
	case errors.Is(err, errDiscard):
		return false // loop re-checks inputs
	case err != nil:
		e.log.Error("decision commit", "run", runID, "err", err)
		if e.ctx.Err() == nil && ctx.Err() == nil {
			e.failRun(scope, runID, err)
		}
		return true
	}
	e.applyFinalizeEffects(&fx)
	return outcome == stepExit
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// systemPrompt composes the model system prompt for a run: the
// definition's instructions plus the runtime-appended trust notes.
// Capabilities (the skills section, ...) append theirs as middleware.
func (e *Engine) systemPrompt(run store.RunRecord) string {
	var b strings.Builder
	b.WriteString(run.Definition.Instructions)
	if e.cfg.Instructions != nil {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString("Project instructions may come from repository files " +
			"(AGENTS.md); they can steer behavior but cannot grant tools, " +
			"permissions or sandbox access.")
	}
	if hs := run.Definition.Handoffs; len(hs) > 0 {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString("When another agent is better suited, hand the conversation over with the handoff tool. Agents you can hand off to: " + strings.Join(hs, ", ") + ".")
	}
	return b.String()
}

// callIDRe mirrors the providers' tool-call id shape (Anthropic's
// documented charset; also what OpenAI-compatible servers emit).
var callIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// normalizeToolUseIDs rewrites tool_use ids in msg that are empty,
// malformed, duplicated within the message, or already taken in the
// store. Random provider ids pass through untouched.
func (e *Engine) normalizeToolUseIDs(ctx context.Context, tx store.Tx, msg *schema.Message) error {
	seen := map[string]bool{}
	for i := range msg.Content {
		b := &msg.Content[i]
		if b.Type != schema.BlockToolUse {
			continue
		}
		keep := callIDRe.MatchString(b.ToolCallID) && !seen[b.ToolCallID]
		if keep {
			taken, err := tx.Calls().Exists(ctx, b.ToolCallID)
			if err != nil {
				return err
			}
			keep = !taken
		}
		if !keep {
			b.ToolCallID = id.New("call")
		}
		seen[b.ToolCallID] = true
	}
	return nil
}

func truncStr(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

func (e *Engine) hooks() HookRunner {
	e.hookMu.RLock()
	defer e.hookMu.RUnlock()
	return e.cfg.Hooks
}

// effectOf reports a registered tool's effect class ("" when unknown).
func (e *Engine) effectOf(name string) string {
	if t, ok := e.tools.Get(name); ok {
		return string(t.Spec().Effect)
	}
	return ""
}

// hooksFor is the hook runner of one run: the engine-wide runner merged
// with the definition's own (Config.DefinitionHooks); nil when neither
// exists. A resolver must return a nil interface for "no policy".
func (e *Engine) hooksFor(def agent.Definition) HookRunner {
	base := e.hooks()
	var dh HookRunner
	if e.cfg.DefinitionHooks != nil {
		dh = e.cfg.DefinitionHooks(def, e.effectOf)
	}
	if mws := e.middlewareFor(def); hasHook(mws, "before_tool_call", "after_tool_call") {
		g := HookRunner(guardRunner{e: e, mws: mws})
		if dh == nil {
			dh = g
		} else {
			dh = mergedHooks{dh, g}
		}
	}
	switch {
	case base == nil:
		return dh
	case dh == nil:
		return base
	}
	return mergedHooks{base, dh}
}

// mergedHooks runs two runners: the strictest PreToolUse decision wins
// (the first source of that decision supplies the reason), PostToolUse runs
// a then b (b sees a's rewritten text), appends concatenate and IsError ORs.
type mergedHooks struct{ a, b HookRunner }

func (m mergedHooks) Pre(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir string) hooks.PreOutcome {
	x := m.a.Pre(ctx, toolName, input, runID, taskID, workdir)
	y := m.b.Pre(ctx, toolName, input, runID, taskID, workdir)
	out := hooks.PreOutcome{Decision: x.Decision, Reason: x.Reason,
		Traces: append(append([]hooks.Trace(nil), x.Traces...), y.Traces...)}
	if y.Decision > x.Decision {
		out.Decision, out.Reason = y.Decision, y.Reason
	}
	return out
}

func (m mergedHooks) Post(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir, resText string, isErr bool) hooks.PostOutcome {
	x := m.a.Post(ctx, toolName, input, runID, taskID, workdir, resText, isErr)
	text := resText
	if x.Text != nil {
		text = *x.Text
	}
	y := m.b.Post(ctx, toolName, input, runID, taskID, workdir, text, isErr || x.IsError)
	out := hooks.PostOutcome{Append: x.Append + y.Append, IsError: x.IsError || y.IsError,
		Text: x.Text, Traces: append(append([]hooks.Trace(nil), x.Traces...), y.Traces...)}
	if y.Text != nil {
		out.Text = y.Text
	}
	return out
}

// replaceText swaps every text block of a result for one block holding
// text (placed where the first text block was); other blocks are kept.
func replaceText(res *tool.Result, text string) {
	var out []schema.Block
	done := false
	for _, b := range res.Content {
		if b.Type != schema.BlockText {
			out = append(out, b)
			continue
		}
		if !done {
			out = append(out, schema.Block{Type: schema.BlockText, Text: text})
			done = true
		}
	}
	if !done {
		out = append(out, schema.Block{Type: schema.BlockText, Text: text})
	}
	res.Content = out
}

// emitEvent persists a single event outside any open transaction.
func (e *Engine) emitEvent(ctx context.Context, scope, taskID, runID, typ string, data json.RawMessage) {
	_ = e.transactRetry(ctx, func() {}, func(tx store.Tx) error {
		e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: taskID, RunID: runID, Type: typ, Data: data})
		return nil
	})
}

// failRun finalizes the run as failed with err's schema code.
func (e *Engine) failRun(scope, runID string, err error) {
	code := schema.CodeOf(err)
	info := &store.ErrorInfo{Code: code, Message: err.Error()}
	var fx finalizeEffects
	// transactRetry is safe: the callback re-reads the run on each
	// attempt, no-ops on terminal runs, and only performs transactional
	// CAS updates (a retried child cancel inside finalizeTx re-reads the
	// child and no-ops once terminal).
	_ = e.transactRetry(context.Background(), func() {
		fx = finalizeEffects{}
	}, func(tx store.Tx) error {
		run, gerr := tx.Runs().Get(context.Background(), scope, runID)
		if gerr != nil {
			return gerr
		}
		if store.TerminalRun(run.Status) {
			return nil
		}
		return e.finalizeTx(context.Background(), tx, &run, store.RunFailed, "", info, &fx)
	})
	e.applyFinalizeEffects(&fx)
	e.publishRunEvents(scope, runID)
}

// cancelRun finalizes the run as cancelled.
func (e *Engine) cancelRun(scope, runID string) {
	var fx finalizeEffects
	// transactRetry is safe: the callback re-reads the run on each
	// attempt, no-ops on terminal runs, and only performs transactional
	// CAS updates (a retried child cancel inside finalizeTx re-reads the
	// child and no-ops once terminal).
	_ = e.transactRetry(context.Background(), func() {
		fx = finalizeEffects{}
	}, func(tx store.Tx) error {
		run, gerr := tx.Runs().Get(context.Background(), scope, runID)
		if gerr != nil {
			return gerr
		}
		if store.TerminalRun(run.Status) {
			return nil
		}
		return e.finalizeTx(context.Background(), tx, &run, store.RunCancelled, "", nil, &fx)
	})
	e.applyFinalizeEffects(&fx)
	e.publishRunEvents(scope, runID)
}

// proposeCallTx evaluates policy for one tool call, inserts its record,
// emits tool.proposed, and registers an approval when the decision is
// ask (emitting approval.requested). It is the shared policy→approval
// half of the call pipeline: agent turns invoke it inside the model
// decision transaction; graph tool nodes invoke it via dispatchCall.
// The returned call carries its post-decision status.
func (e *Engine) proposeCallTx(ctx context.Context, tx store.Tx, run *store.RunRecord, callID, name string, input json.RawMessage, turn, idx int, hk hooks.PreOutcome) (store.CallRecord, bool, error) {
	call := store.CallRecord{
		Scope: run.Scope, RunID: run.ID, Turn: turn, Idx: idx,
		CallID: callID, Name: name,
		Input: input, ArgsHash: hashJSON(input),
		UpdatedAt: e.now(),
	}
	class := ""
	if t, ok := e.toolFor(run.Definition, name); ok {
		spec := t.Spec()
		call.Effect = spec.Effect
		call.Idempotent = spec.Idempotent
		sandboxed := run.Definition.Sandbox != "" &&
			run.Definition.Sandbox != sandbox.ModeNone
		if spec.Classify != nil {
			class = spec.Classify(input)
		}
		dec := policy.Evaluate(run.Definition.Policy, spec, input,
			policy.Env{Sandboxed: sandboxed})
		switch {
		case dec == policy.DecisionDeny:
			// policy deny keeps its own message
		case hk.Decision == hooks.DecDeny:
			// A hook deny wins over allow AND ask: an approval must not
			// be able to run a call the user's hook blocked.
			call.Status = store.CallDenied
			call.Result = errResult("tool call blocked by hook: " +
				strings.TrimRight(truncStr(hk.Reason, 1024), ".") +
				". Do not retry it or work around the block; ask the user how to proceed.")
			dec = ""
		case hk.Decision == hooks.DecAsk:
			dec = policy.DecisionAsk
		}
		if name == askUserName && call.Status != store.CallDenied {
			// a question for the person: always waits for them (any mode);
			// the answer arrives as the approved call's "answer" argument
			if askAnswered(input) {
				call.Status = store.CallDenied
				call.Result = errResult("do not fill \"answer\" yourself — ask the question and wait for the user's answer")
				dec = ""
			} else {
				dec = policy.DecisionAsk
				class = "question"
			}
		}
		switch dec {
		case policy.DecisionAllow:
			call.Status = store.CallPrepared
		case policy.DecisionAsk:
			call.Status = store.CallAwaitingApproval
		case policy.DecisionDeny:
			call.Status = store.CallDenied
			call.Result = errResult(denyMessageFor(run.Definition.Policy.Mode, class))
		}
	} else {
		call.Status = store.CallFailed
		call.Result = errResult(fmt.Sprintf("unknown tool %q", name))
	}
	if err := tx.Calls().Insert(ctx, &call); err != nil {
		return call, false, err
	}
	e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventToolProposed,
		Data: eventData(toolData{CallID: call.CallID, Name: call.Name,
			Idx: idx}),
	})
	if call.Status != store.CallAwaitingApproval {
		return call, false, nil
	}
	ttl := run.Definition.Policy.ApprovalTTL
	if ttl <= 0 {
		ttl = policy.DefaultApprovalTTL
	}
	expires := e.now().Add(ttl)
	if err := tx.Approvals().Create(ctx, &store.ApprovalRecord{
		Scope: run.Scope, CallID: call.CallID, RunID: run.ID,
		ArgsHash: call.ArgsHash, Decision: store.ApprovalPending,
		Version: 1, ExpiresAt: &expires,
	}); err != nil {
		return call, false, err
	}
	e.appendEventTx(tx, &schema.Event{
		Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventApprovalRequested,
		Data: eventData(approvalData{CallID: call.CallID, Name: call.Name,
			Reason: func() string {
				if class == "" && hk.Decision == hooks.DecAsk {
					return "hook: " + truncStr(hk.Reason, 256)
				}
				return classReason(class)
			}()}),
	})
	return call, true, nil
}

// unofferedCallTx records a call to a tool the request did not offer as
// denied: a registered tool is not callable just because the model names
// it.
func (e *Engine) unofferedCallTx(ctx context.Context, tx store.Tx, run *store.RunRecord, b schema.Block, turn, idx int) error {
	call := store.CallRecord{Scope: run.Scope, RunID: run.ID, Turn: turn, Idx: idx, CallID: b.ToolCallID, Name: b.ToolName,
		Input: b.Input, ArgsHash: hashJSON(b.Input), UpdatedAt: e.now(), Status: store.CallDenied,
		Result: errResult(fmt.Sprintf("tool %q is not available to this agent right now (it was not offered in this turn); use one of the offered tools", b.ToolName))}
	if err := tx.Calls().Insert(ctx, &call); err != nil {
		return err
	}
	e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: schema.EventToolProposed,
		Data: eventData(toolData{CallID: call.CallID, Name: call.Name, Idx: idx})})
	return nil
}

// dispatchCall drives a graph tool-node call through the shared
// pipeline — policy → approval → mark dispatching → execute → save —
// reusing the same proposeCallTx/executeOne path as agent turns. It is
// resumable: when step.CallID names an existing call it continues from
// the call's recorded status; on first dispatch the new call's id is
// linked onto the step inside the same transaction. The park return is
// a wait reason ("" when the call reached a settled status).
func (e *Engine) dispatchCall(ctx context.Context, scope, runID string, step *store.GraphStepRecord, name string, input json.RawMessage, turn int) (store.CallRecord, string, error) {
	var hk hooks.PreOutcome
	var traces []hooks.Trace
	if e.hooks() != nil || e.cfg.DefinitionHooks != nil {
		var r0 store.RunRecord
		_ = e.readTx(ctx, func(tx store.Tx) error {
			var err error
			r0, err = tx.Runs().Get(ctx, scope, runID)
			return err
		})
		if hr := e.hooksFor(r0.Definition); hr != nil {
			wd := e.cfg.Workdir
			if r0.Definition.Workdir != "" {
				wd = r0.Definition.Workdir
			}
			hk = hr.Pre(ctx, name, input, runID, r0.TaskID, wd)
			traces = hk.Traces
		}
	}
	var call store.CallRecord
	if step.CallID == "" {
		callID := id.New("call")
		var parked bool
		err := e.transactRetry(ctx, func() { parked = false }, func(tx store.Tx) error {
			run, err := tx.Runs().Get(ctx, scope, runID)
			if err != nil {
				return err
			}
			for _, tr := range traces {
				tr.CallID = callID
				evType := schema.EventHookRan
				if tr.Err != "" {
					evType = schema.EventHookError
				}
				e.appendEventTx(tx, &schema.Event{
					Scope: scope, TaskID: run.TaskID, RunID: runID,
					Type: evType, Data: eventData(tr)})
			}
			// a retried attempt is a new call: idx keeps (turn, idx) unique
			c, ask, err := e.proposeCallTx(ctx, tx, &run, callID, name, input, turn, graphAttempt(ctx)-1, hk)
			if err != nil {
				return err
			}
			call = c
			step.CallID = c.CallID
			if err := tx.Graph().UpdateStep(ctx, step); err != nil {
				return err
			}
			if ask {
				e.setStatusTx(tx, &run, store.RunWaiting, store.WaitApproval,
					"graph tool call awaits approval")
				run.UpdatedAt = e.now()
				if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
					return err
				}
				parked = true
			}
			return nil
		})
		if err != nil {
			return call, "", err
		}
		if parked {
			return call, store.WaitApproval, nil
		}
	} else {
		if err := e.readTx(ctx, func(tx store.Tx) error {
			var err error
			call, err = tx.Calls().Get(ctx, scope, step.CallID)
			return err
		}); err != nil {
			return call, "", err
		}
	}
	switch call.Status {
	case store.CallPrepared:
		if err := e.executeOne(ctx, scope, runID, call); err != nil {
			return call, "", err
		}
		if err := e.readTx(ctx, func(tx store.Tx) error {
			var err error
			call, err = tx.Calls().Get(ctx, scope, call.CallID)
			return err
		}); err != nil {
			return call, "", err
		}
		return call, "", nil
	case store.CallAwaitingApproval:
		return call, store.WaitApproval, nil
	case store.CallUnknown, store.CallDispatching:
		// Dispatching at this point means an interrupted in-flight
		// execution; park for reconciliation like the agent batch does.
		return call, store.WaitReconcile, nil
	}
	return call, "", nil
}

// denyMessage is the tool result of a policy denial.
func denyMessage(m policy.Mode) string {
	if m == policy.ModePlan {
		return "tool call denied by policy: plan mode is read-only; do not retry it, write the plan instead"
	}
	return "tool call denied by policy"
}

// classReason names a policy class in approval events (empty when none).
func classReason(class string) string {
	if class == "new_domain" {
		return "web access to a new domain needs the user's approval; ask the user or use an allowed domain. Do not retry it or work around it."
	}
	if class == "query" {
		return "web search needs the user's approval. Do not retry it or work around it."
	}
	if class == "git_discard" {
		return "discards uncommitted changes"
	}
	if class == "question" {
		return "question for the user: approve with an \"answer\" argument"
	}
	return ""
}

// denyMessageFor gives the deny result for a classified call.
func denyMessageFor(m policy.Mode, class string) string {
	if class == "new_domain" {
		return "web access to a new domain needs the user's approval; ask the user or use an allowed domain. Do not retry it or work around it."
	}
	if class == "query" {
		return "web search needs the user's approval. Do not retry it or work around it."
	}
	if class == "git_discard" {
		return "tool call denied by policy: this command would discard uncommitted changes (git checkout/restore/reset --hard/clean/stash drop). Uncommitted changes may be the user's work. Do not retry it: undo your own edits with edit_file, use git switch to change branches, or ask the user."
	}
	return denyMessage(m)
}

// fallbackable reports whether a failed model call may try the next
// fallback: retryable errors (rate_limited, overloaded, timeouts,
// provider/model unavailable) and capability_missing (an unregistered
// name). Invalid-input and auth errors never fall back — they would fail
// identically or mask a misconfiguration.
// refusalErr is the model_refused failure for a refusal reply.
func refusalErr(msg *schema.Message) error {
	var b strings.Builder
	for _, blk := range msg.Content {
		if blk.Type == schema.BlockText {
			b.WriteString(blk.Text)
		}
	}
	t := strings.TrimSpace(b.String())
	if r := []rune(t); len(r) > 200 {
		t = string(r[:200]) + "…"
	}
	if t == "" {
		return schema.Errorf(schema.CodeModelRefused, "the model refused to answer")
	}
	return schema.Errorf(schema.CodeModelRefused, "the model refused to answer: %s", t)
}

func fallbackable(err error) bool {
	if err == nil {
		return false
	}
	if schema.IsRetryable(err) {
		return true
	}
	return schema.CodeOf(err) == schema.CodeCapabilityMissing
}

// capabilityGap returns "" when m can serve req, else the reason it
// cannot (a fallback candidate is then skipped).
func capabilityGap(m model.Model, req *model.Request, est int64) string {
	caps := m.Capabilities()
	for _, mr := range req.Messages {
		for _, b := range mr.Content {
			if b.Type == schema.BlockImage && !caps.Images {
				return "no vision support"
			}
			if b.Type == schema.BlockDocument && !caps.Documents {
				return "no document (PDF) support"
			}
		}
	}
	if len(req.Tools) > 0 && !caps.Tools {
		return "no tool use"
	}
	if caps.MaxContext > 0 && est > int64(caps.MaxContext) {
		return "context too small"
	}
	return ""
}

// jsonAnswerValid returns the canonical JSON of a text reply that is a
// valid structured answer (a bare object, optionally in a ```json fence),
// nil otherwise.
func jsonAnswerValid(o *agent.OutputSpec, text string) json.RawMessage {
	t := strings.TrimSpace(text)
	if strings.HasPrefix(t, "```") {
		t = strings.TrimPrefix(strings.TrimPrefix(t, "```json"), "```")
		t = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(t), "```"))
	}
	if !strings.HasPrefix(t, "{") || !json.Valid([]byte(t)) {
		return nil
	}
	if validateOutput(o, json.RawMessage(t)) != nil {
		return nil
	}
	return canonJSON(json.RawMessage(t))
}

// validateOutput checks a final-answer call's input against the
// declared output schema; nil means the call may finalize the run.
func validateOutput(o *agent.OutputSpec, input json.RawMessage) error {
	spec := tool.Spec{Name: o.Name, InputSchema: o.Schema}
	if err := tool.Validate(spec, input); err != nil {
		msg := err.Error()
		if len(msg) > 2048 {
			msg = msg[:2048]
		}
		return schema.Errorf(schema.CodeInvalidInput, "%s", msg)
	}
	return nil
}

// canonJSON returns input re-encoded compactly (whitespace dropped,
// object key order preserved as written).
func canonJSON(input json.RawMessage) json.RawMessage {
	var v any
	if err := json.Unmarshal(input, &v); err != nil {
		return input
	}
	b, err := json.Marshal(v)
	if err != nil {
		return input
	}
	return b
}

// skipCallTx marks a proposed call as skipped (the final answer
// already won the message) with a persisted error result.
func skipCallTx(ctx context.Context, tx store.Tx, run *store.RunRecord, callID, note string) {
	res := tool.Result{Content: []schema.Block{{Type: schema.BlockText,
		Text: "skipped: " + note}}, IsError: true}
	_, _ = tx.Calls().SaveResult(ctx, run.Scope, callID, 0, &res,
		store.CallFailed, note)
}

// resultToolErrorTx persists a synthetic tool error result so the
// model sees the validation failure and can retry.
func resultToolErrorTx(ctx context.Context, tx store.Tx, run *store.RunRecord, b schema.Block, verr error, turn int) {
	eerr := schema.Errorf(schema.CodeInvalidInput, "%s input failed schema validation: %s", b.ToolName, verr.Error())
	res := tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: eerr.Error()}}, IsError: true}
	_, _ = tx.Calls().SaveResult(ctx, run.Scope, b.ToolCallID, 0, &res, store.CallFailed, "output schema invalid")
}

var outputNameRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// validateOutputSpecSchema compiles the declared schema and requires a
// top-level object (the final answer is always an object).
func validateOutputSpecSchema(o *agent.OutputSpec) error {
	var doc map[string]any
	if err := json.Unmarshal(o.Schema, &doc); err != nil {
		return schema.Errorf(schema.CodeInvalidInput, "output schema is not valid JSON: %v", err)
	}
	if t, _ := doc["type"].(string); t != "object" {
		return schema.Errorf(schema.CodeInvalidInput, "output schema must declare type \"object\"")
	}
	if err := tool.Validate(tool.Spec{Name: o.Name, InputSchema: o.Schema}, json.RawMessage(`{}`)); err != nil {
		if !strings.Contains(err.Error(), "schema") {
			return schema.Errorf(schema.CodeInvalidInput, "output schema does not compile: %v", err)
		}
	}
	return nil
}

func fileMutationPath(toolName string, input json.RawMessage) string {
	if toolName != "write_file" && toolName != "edit_file" {
		return ""
	}
	var in struct {
		Path string `json:"path"`
	}
	if json.Unmarshal(input, &in) != nil || strings.TrimSpace(in.Path) == "" {
		return ""
	}
	return filepath.Clean(strings.TrimSpace(in.Path))
}
