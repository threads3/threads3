// Tool execution: proposing and dispatching calls (policy, hooks,
// approval records), running a tool (sandbox, workdir, remote, procs,
// hidden paths) and saving its result.

package engine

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

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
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
		return e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: run.TaskID, RunID: run.ID,
			Type: schema.EventToolStarted,
			Data: eventData(toolData{CallID: c.CallID, Name: c.Name,
				Idx: c.Idx, Attempt: attempt}),
		})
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
	var status string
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
		// outside an agent thread nothing can pause a tool for a person
		res, status, _ = e.runTool(WithPrincipal(ctx, principal), taskID, scope, def, t, call, attempt)
	}

	// If the engine is shutting down, leave the call dispatching — the
	// next Open decides its fate. If only the run's work ctx ended
	// (Cancel), the tool returned: mark cancelled per the contract.
	select {
	case <-ctx.Done():
		if e.ctx.Err() == nil {
			if err := e.saveCallResult(scope, runID, taskID, call.CallID, attempt,
				errResult("cancelled"), store.CallCancelled); err != nil {
				e.log.Error("save cancelled call", "call", call.CallID, "err", err)
			}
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
		*res = prebuilt.ApplyPost(*res, po)
		for _, tr := range po.Traces {
			tr.CallID = call.CallID
			evType := schema.EventHookRan
			if tr.Err != "" {
				evType = schema.EventHookError
			}
			e.emitEvent(ctx, scope, taskID, runID, evType, eventData(tr))
		}
	}
	return e.saveCallResult(scope, runID, taskID, call.CallID, attempt, res, status)
}

// runTool executes the tool under its timeout, recovering panics into
// is_error results. Spec.Timeout == 0 selects the 120s default;
// tool.NoTimeout opts out (the tool manages its own bound, e.g. `task`
// waiting on a child run's budget). pause is a kernel interrupt the tool
// returned (a call it made waits for a person, e.g. js_eval's): the call
// has no outcome yet.
func (e *Engine) runTool(ctx context.Context, taskID, scope string, def agent.Definition, t tool.Tool, call store.CallRecord, attempt int) (res *tool.Result, status string, pause error) {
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
		e.logTx("emit "+eventType, call.RunID, e.transact(context.Background(), func(tx store.Tx) error {
			return e.appendEventTx(tx, &schema.Event{
				Scope: call.Scope, TaskID: taskID, RunID: call.RunID,
				Type: eventType, Data: eventData(data),
			})
		}))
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
		return errResult("workdir unavailable: " + werr.Error()), store.CallFailed, nil
	}
	mode := def.Sandbox
	if mode == "" {
		mode = e.cfg.DefaultSandbox
	}
	remoteCall := def.Environment != "" && (e.cfg.Remote == nil || remoteHandles(e.cfg.Remote, def.Environment, spec.Name))
	if lr, ok := t.(tool.LocalRouter); ok && remoteCall && lr.RunsLocally(call.Input) {
		remoteCall = false
	}
	// a call classified outside_sandbox was allowed as such by the policy
	// (or approved by a person): it runs without the sandbox
	outside := spec.Classify != nil && !remoteCall && spec.Classify(call.Input) == tool.ClassOutsideSandbox
	if e.cfg.RequireSandbox && spec.Effect == tool.EffectExec && !remoteCall &&
		(mode == "" || mode == sandbox.ModeNone || outside) {
		return errResult("capability_missing: unsandboxed execution is disabled on this server (sandbox " +
			strconv.Quote(string(mode)) + "); choose a sandbox or start the server with --exec-unsandboxed"), store.CallFailed, nil
	}
	if outside {
		mode = sandbox.ModeNone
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
	func() {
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
		return res, status, nil
	}
	if kernel.IsInterrupt(err) {
		return nil, "", err
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return errResult(fmt.Sprintf("tool timed out after %s", timeout)), store.CallFailed, nil
		}
		return errResult(err.Error()), store.CallFailed, nil
	}
	if call.Note == noteEditedByReviewer && call.Name != askUserName { // an answer is not an edit
		// the model proposed other arguments: say what actually ran
		r.Content = append([]schema.Block{{Type: schema.BlockText,
			Text: "[the reviewer edited the arguments before approving; this call ran with: " + clip.Bytes(string(call.Input), 2000) + "]\n"}}, r.Content...)
	}
	res = &r
	if r.IsError {
		return res, store.CallFailed, nil
	}
	return res, store.CallSucceeded, nil
}

// saveCallResult persists a call outcome and emits tool.completed.
// Oversized text blocks are offloaded to the blob store BEFORE the
// transaction; their refs register inside it.
func (e *Engine) saveCallResult(scope, runID, taskID, callID string, attempt int, res *tool.Result, status string) error {
	refs := e.offloadResult(context.Background(), res)
	if res != nil && e.cfg.Blobs != nil {
		// large media (a PDF read_file returned) leave the call record too;
		// the tool_result message carries the ref and is restored on read
		res.Content = e.offloadBlocks(context.Background(), res.Content)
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
			attempt, res, status, "")
		if err != nil {
			return err
		}
		if dup {
			return nil // attempt already consumed (T08)
		}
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
				run.Usage.Add(res.Usage)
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
		return e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: taskID, RunID: runID,
			Type: schema.EventToolCompleted,
			Data: eventData(toolData{CallID: callID, Attempt: attempt,
				IsError: res != nil && res.IsError}),
		})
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

// proposeCallTx decides one graph tool-node call (gate, shared with agent
// turns), inserts its record, emits tool.proposed and, when the decision
// is ask, registers the approval (approval.requested). The returned call
// carries its post-decision status.
func (e *Engine) proposeCallTx(ctx context.Context, tx store.Tx, run *store.RunRecord, callID, name string, input json.RawMessage, turn, idx int, hk hooks.PreOutcome) (store.CallRecord, bool, error) {
	call := store.CallRecord{
		Scope: run.Scope, RunID: run.ID, Turn: turn, Idx: idx,
		CallID: callID, Name: name,
		Input: input, ArgsHash: hashJSON(input),
		UpdatedAt: e.now(),
	}
	reason := ""
	if t, ok := e.toolFor(run.Definition, name); ok {
		spec := t.Spec()
		call.Effect, call.Idempotent = spec.Effect, spec.Idempotent
		v := e.gate(run.Definition, spec, name, input, hk)
		switch v.Decision {
		case policy.DecisionAllow:
			call.Status = store.CallPrepared
		case policy.DecisionAsk:
			call.Status, reason = store.CallAwaitingApproval, v.Reason
		default:
			call.Status, call.Result = store.CallDenied, errResult(v.Deny)
		}
	} else {
		call.Status = store.CallFailed
		call.Result = errResult(fmt.Sprintf("unknown tool %q", name))
	}
	if call.Status == store.CallAwaitingApproval {
		return call, true, e.requestApprovalTx(ctx, tx, *run, &call, reason)
	}
	if err := tx.Calls().Insert(ctx, &call); err != nil {
		return call, false, err
	}
	return call, false, e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: schema.EventToolProposed,
		Data: eventData(toolData{CallID: call.CallID, Name: call.Name, Idx: idx})})
}

// requestApprovalTx inserts a call awaiting approval with its pending
// approval (expiring after the policy's TTL) and emits tool.proposed +
// approval.requested — for agent turns (parkApprovalsTx) and graph tool
// nodes (proposeCallTx) alike.
func (e *Engine) requestApprovalTx(ctx context.Context, tx store.Tx, run store.RunRecord, call *store.CallRecord, reason string) error {
	call.Status = store.CallAwaitingApproval
	if err := tx.Calls().Insert(ctx, call); err != nil {
		return err
	}
	ttl := run.Definition.Policy.ApprovalTTL
	if ttl <= 0 {
		ttl = policy.DefaultApprovalTTL
	}
	expires := e.now().Add(ttl)
	if err := tx.Approvals().Create(ctx, &store.ApprovalRecord{Scope: run.Scope, CallID: call.CallID, RunID: run.ID,
		ArgsHash: call.ArgsHash, Decision: store.ApprovalPending, Version: 1, ExpiresAt: &expires}); err != nil {
		return err
	}
	if err := e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: schema.EventToolProposed,
		Data: eventData(toolData{CallID: call.CallID, Name: call.Name, Idx: call.Idx})}); err != nil {
		return err
	}
	if err := e.appendEventTx(tx, &schema.Event{Scope: run.Scope, TaskID: run.TaskID, RunID: run.ID, Type: schema.EventApprovalRequested,
		Data: eventData(approvalData{CallID: call.CallID, Name: call.Name, Reason: reason})}); err != nil {
		return err

		// dispatchCall drives a graph tool-node call through the pipeline —
		// gate → approval → mark dispatching → execute → save. It is
		// resumable: when step.CallID names an existing call it continues from
		// the call's recorded status; on first dispatch the new call's id is
		// linked onto the step inside the same transaction. The park return is
		// a wait reason ("" when the call reached a settled status).
	}
	return nil
}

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
				if err := e.appendEventTx(tx, &schema.Event{
					Scope: scope, TaskID: run.TaskID, RunID: runID,
					Type: evType, Data: eventData(tr)}); err != nil {

					// a retried attempt is a new call: idx keeps (turn, idx) unique
					return err
				}
			}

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
				if err := e.setStatusTx(tx, &run, store.RunWaiting, store.WaitApproval,
					"graph tool call awaits approval"); err != nil {
					return err
				}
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

// remoteHandles reports whether a tool of a run in environment env
// executes remotely (EnvRemoteExecutor when the executor knows per
// environment).
func remoteHandles(r RemoteExecutor, env, name string) bool {
	if er, ok := r.(EnvRemoteExecutor); ok {
		return er.HandlesIn(env, name)
	}
	return r.Handles(name)
}
