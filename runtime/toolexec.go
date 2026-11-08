// Tool execution: proposing and dispatching calls (policy, hooks,
// approval records), running a tool (sandbox, workdir, remote, procs,
// hidden paths) and saving its result.

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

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
	var st *State
	if call.Name == interpName && !remoteCall {
		// js_eval's persistent `state`
		st = e.loadState(ctx, scope, taskID, call.RunID)
		tc.State = st.scopedTo(interpName)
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
