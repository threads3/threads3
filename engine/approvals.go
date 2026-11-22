// Approvals and reconciliation: Decide / DecideBatch, edited arguments,
// settling approval records, resolving unknown-outcome calls.

package engine

import (
	"context"
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

// Decide resolves a pending approval via version CAS; a second concurrent
// decider gets state_conflict (T09). When no approval remains pending the
// run returns to queued.
func (e *Engine) Decide(ctx context.Context, d Decision) error {
	return e.DecideBatch(ctx, []Decision{d})
}

// DecideBatch applies several approval verdicts atomically (one
// transaction: all land or none) — "approve the whole turn". Each
// decision is checked exactly like Decide (pending, not expired, args
// hash, edited arguments re-validated).
func (e *Engine) DecideBatch(ctx context.Context, ds []Decision) error {
	scope := ScopeOf(ctx)
	if len(ds) == 0 || len(ds) > 100 {
		return schema.Errorf(schema.CodeInvalidInput, "1-100 decisions per batch")
	}
	seen := map[string]bool{}
	for i := range ds {
		d := &ds[i]
		if seen[d.CallID] {
			return schema.Errorf(schema.CodeInvalidInput, "duplicate decision for %s", d.CallID)
		}
		seen[d.CallID] = true
		if len(d.Input) > 0 && !d.Approve {
			return schema.Errorf(schema.CodeInvalidInput, "edited arguments only apply to an approval")
		}
		if d.Respond && (d.Approve || strings.TrimSpace(d.Message) == "") {
			return schema.Errorf(schema.CodeInvalidInput, "a response needs a message and no approval")
		}
		if utf8.RuneCountInString(d.Message) > 2000 {
			return schema.Errorf(schema.CodeInvalidInput, "rejection message too long (max 2000 characters)")
		}
		if len(d.Input) > 0 {
			var err error
			if d.Input, err = e.checkEditedInput(ctx, scope, d.CallID, d.Input); err != nil {
				return err
			}
		}
	}
	runs := map[string]bool{}
	// transactRetry is safe: every attempt re-reads the approvals, so an
	// already decided/expired approval still returns its explicit
	// conflict, while a CAS loss on the sibling call/run rows inside
	// settleApprovalTx retries cleanly. runs is reset per attempt.
	err := e.transactRetry(ctx, func() { runs = map[string]bool{} }, func(tx store.Tx) error {
		for _, d := range ds {
			ap, err := tx.Approvals().Get(ctx, scope, d.CallID)
			if err != nil {
				return err
			}
			switch ap.Decision {
			case store.ApprovalPending:
			case store.ApprovalExpired:
				return schema.Errorf(schema.CodeStateConflict, "approval %s expired", d.CallID)
			default:
				return schema.Errorf(schema.CodeStateConflict, "approval %s already decided", d.CallID)
			}
			if ap.ExpiresAt != nil && !e.now().Before(*ap.ExpiresAt) {
				return schema.Errorf(schema.CodeStateConflict, "approval %s expired", d.CallID)
			}
			if d.ExpectedArgsHash != "" && d.ExpectedArgsHash != ap.ArgsHash {
				return schema.Errorf(schema.CodeStateConflict, "approval %s args hash mismatch", d.CallID)
			}
			wantVersion := ap.Version
			if d.ExpectedVersion > 0 {
				wantVersion = d.ExpectedVersion
			}
			decision := store.ApprovalDenied
			if d.Approve || d.Respond {
				decision = store.ApprovalApproved
			}
			var respond *string
			if d.Respond {
				respond = &d.Message
			}
			if _, err := tx.Approvals().Decide(ctx, scope, d.CallID, decision, d.Actor, wantVersion, e.now()); err != nil {
				return err
			}
			runID, err := e.settleApprovalTx(ctx, tx, ap, decision, d.Actor, prebuilt.RejectText(d.Message), d.Input, respond)
			if err != nil {
				return err
			}
			if runID != "" {
				runs[runID] = true
				parent, err := e.wakeGraphParentTx(ctx, tx, scope, runID)
				if err != nil {
					return err
				}
				if parent != "" {
					runs[parent] = true
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for runID := range runs {
		e.publishRunEvents(scope, runID)
	}
	if len(runs) > 0 {
		e.notify()
	}
	return nil
}

// settleApprovalTx applies a resolved approval to its call, emits
// approval.resolved, and re-queues the run when no approval remains
// pending. denyText is the tool_result shown to the model on denial.
func (e *Engine) settleApprovalTx(ctx context.Context, tx store.Tx, ap store.ApprovalRecord, decision, actor, denyText string, edited json.RawMessage, respond *string) (string, error) {
	call, err := tx.Calls().Get(ctx, ap.Scope, ap.CallID)
	if err != nil {
		return "", err
	}
	ad := approvalData{CallID: ap.CallID, Name: call.Name, Decision: decision, Actor: actor}
	switch {
	case respond != nil:
		// answered in the tool's place: settled with the answer, never run
		res := tool.TextResult(*respond, false)
		call.Status, call.Result, call.Note = store.CallSucceeded, &res, noteRespondedByReviewer
		ad.Responded = true
	case decision == store.ApprovalApproved:
		call.Status = store.CallPrepared
		if len(edited) > 0 && hashJSON(edited) != call.ArgsHash {
			ad.Edited, ad.Input, ad.OriginalArgsHash = true, edited, call.ArgsHash
			call.Input, call.ArgsHash, call.Note = edited, hashJSON(edited), noteEditedByReviewer
		}
	default:
		call.Status = store.CallDenied
		call.Result = errResult(denyText)
	}
	call.UpdatedAt = e.now()
	if err := tx.Calls().Update(ctx, &call); err != nil {
		return "", err
	}
	run, err := tx.Runs().Get(ctx, ap.Scope, ap.RunID)
	if err != nil {
		return "", err
	}
	if e.cfg.testHooks != nil && e.cfg.testHooks.beforeSettleEvent != nil {
		e.cfg.testHooks.beforeSettleEvent()
	}
	if err := e.appendEventTx(tx, &schema.Event{
		Scope: ap.Scope, TaskID: run.TaskID, RunID: run.ID,
		Type: schema.EventApprovalResolved,
		Data: eventData(ad),
	}); err != nil {
		return "", err
	}
	pending, err := tx.Approvals().PendingForRun(ctx, ap.Scope, run.ID)
	if err != nil {
		return "", err
	}
	if len(pending) == 0 && run.Status == store.RunWaiting && run.WaitReason == store.WaitApproval {
		if err := e.setStatusTx(tx, &run, store.RunQueued, "", "approvals resolved"); err != nil {
			return "", err
		}
		run.UpdatedAt = e.now()
		if err := tx.Runs().Update(ctx, &run, run.Version); err != nil {
			return "", err
		}
	}
	return run.ID, nil
}

// normalizeResolution validates a Resolution's action and its requirements.
func normalizeResolution(res *Resolution) error {
	switch res.Action {
	case ResolveRequery:
	case ResolveConfirmApplied, ResolveConfirmNotApplied:
		if strings.TrimSpace(res.Note) == "" {
			return schema.Errorf(schema.CodeInvalidInput,
				"%s requires a note declaring what happened", res.Action)
		}
	case ResolveAuthorizeRetry:
		if !res.RiskAcknowledged {
			return schema.Errorf(schema.CodeInvalidInput,
				"authorize_retry requires risk_acknowledged")
		}
	case ResolveAbandon:
	default:
		return schema.Errorf(schema.CodeInvalidInput,
			"unknown resolution action %q", res.Action)
	}
	return nil
}

// ResolveOperation resolves a call left in an unknown state by a crash.
// Actions (Engine.ResolveOperation): requery consults a RecoverableTool,
// confirm_applied / confirm_not_applied save a user declaration,
// authorize_retry re-executes under acknowledged duplicate-effect risk,
// abandon feeds an unknown-effect error to the model. Every resolution
// writes a reconciliations audit row (deduplicated by RequestID — a
// repeat returns the stored row unchanged) and emits tool.reconciled.
// It returns the audit record that applies to this request.
func (e *Engine) ResolveOperation(ctx context.Context, res Resolution) (store.ReconciliationRecord, error) {
	scope := ScopeOf(ctx)

	// Resolve the call inside the caller's scope first so cross-scope
	// requests get not_found rather than a validation error.
	var call store.CallRecord
	var requeryResult *tool.Result
	requeryKnown := false
	err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		call, err = tx.Calls().Get(ctx, scope, res.CallID)
		return err
	})
	if err != nil {
		return store.ReconciliationRecord{}, err
	}
	if err := normalizeResolution(&res); err != nil {
		return store.ReconciliationRecord{}, err
	}
	if res.RequestID == "" {
		res.RequestID = "auto:" + id.New("recon")
	}
	if res.Action == ResolveRequery {
		t, _ := e.tools.Get(call.Name)
		rt, ok := t.(tool.RecoverableTool)
		if !ok {
			return store.ReconciliationRecord{}, schema.Errorf(
				schema.CodeCapabilityMissing,
				"tool %s cannot requery its outcome", call.Name)
		}
		var wd string
		var runDef agent.Definition
		if rerr := e.readTx(ctx, func(tx store.Tx) error {
			run, err := tx.Runs().Get(ctx, scope, call.RunID)
			runDef = run.Definition
			return err
		}); rerr != nil {
			return store.ReconciliationRecord{}, rerr
		}
		if w, werr := e.runWorkdir(runDef); werr != nil {
			return store.ReconciliationRecord{}, schema.Errorf(schema.CodeStateConflict, "workdir unavailable: %v", werr)
		} else {
			wd = w
		}
		r, known, err := rt.Reconcile(ctx, tool.Call{
			Scope: scope, RunID: call.RunID, CallID: call.CallID,
			Input: call.Input, Workdir: wd,
		})
		if err != nil {
			return store.ReconciliationRecord{}, err
		}
		if known {
			requeryKnown = true
			requeryResult = &r
		}
	}

	var stored store.ReconciliationRecord
	var runID string
	// transactRetry is safe: every attempt re-reads the call/run rows,
	// Reconciliations().Dedupe is idempotent on a duplicate RequestID
	// (returns the stored verdict), and the requery result captured
	// above is read-only input. Outputs are reset per attempt.
	err = e.transactRetry(ctx, func() {
		stored, runID = store.ReconciliationRecord{}, ""
	}, func(tx store.Tx) error {
		call, err := tx.Calls().Get(ctx, scope, res.CallID)
		if err != nil {
			return err
		}
		run, err := tx.Runs().Get(ctx, scope, call.RunID)
		if err != nil {
			return err
		}
		runID = run.ID

		rec := &store.ReconciliationRecord{
			Scope: scope, CallID: res.CallID, Action: res.Action,
			Actor: res.Actor, Note: res.Note, RequestID: res.RequestID,
			CreatedAt: e.now(),
		}
		switch res.Action {
		case ResolveRequery:
			rec.Source = store.SourceProviderObserved
		default:
			rec.Source = store.SourceUserAsserted
		}
		var inserted bool
		stored, inserted, err = tx.Reconciliations().Dedupe(ctx, rec)
		if err != nil {
			return err
		}
		if !inserted {
			return nil // duplicate request id — original already applied
		}
		if call.Status != store.CallUnknown {
			return schema.Errorf(schema.CodeStateConflict,
				"call %s status %s is not unknown", res.CallID, call.Status)
		}
		if err := e.appendEventTx(tx, &schema.Event{
			Scope: scope, TaskID: run.TaskID, RunID: run.ID,
			Type: schema.EventToolReconciled,
			Data: eventData(map[string]any{
				"call_id": call.CallID, "name": call.Name,
				"action": stored.Action, "source": stored.Source,
				"actor": stored.Actor, "seq": stored.Seq,
			}),
		}); err != nil {
			return err
		}

		switch res.Action {
		case ResolveRequery:
			if requeryKnown {
				call.Result = requeryResult
				call.Note = store.SourceProviderObserved
				if requeryResult.IsError {
					call.Status = store.CallFailed
				} else {
					call.Status = store.CallSucceeded
				}
			}
			// still unknown: keep status; the audit row records the query
		case ResolveConfirmApplied:
			call.Status = store.CallSucceeded
			call.Result = okResult("[user_asserted] " + res.Note)
			call.Note = store.SourceUserAsserted
		case ResolveConfirmNotApplied, ResolveAuthorizeRetry:
			call.Status = store.CallPrepared
			call.Note = store.SourceUserAsserted
		case ResolveAbandon:
			call.Status = store.CallFailed
			call.Result = errResult("operation abandoned by user; effect unknown")
			call.Note = store.SourceUserAsserted
		}
		call.UpdatedAt = e.now()
		if err := tx.Calls().Update(ctx, &call); err != nil {
			return err
		}
		// When no unknown call remains, resume the run.
		calls, err := tx.Calls().ListByRun(ctx, scope, run.ID)
		if err != nil {
			return err
		}
		unknown := false
		for _, c := range calls {
			if c.Status == store.CallUnknown {
				unknown = true
			}
		}
		if !unknown && run.Status == store.RunWaiting && run.WaitReason == store.WaitReconcile {
			if err := e.setStatusTx(tx, &run, store.RunQueued, "", "reconciled"); err != nil {
				return err
			}
			run.UpdatedAt = e.now()
			return tx.Runs().Update(ctx, &run, run.Version)
		}
		return nil
	})
	if err != nil {
		return store.ReconciliationRecord{}, err
	}
	if runID != "" {
		e.publishRunEvents(scope, runID)
		e.notify()
	}
	return stored, nil
}

// Reconciliations returns a call's resolution audit history.
func (e *Engine) Reconciliations(ctx context.Context, callID string) ([]store.ReconciliationRecord, error) {
	scope := ScopeOf(ctx)
	var recs []store.ReconciliationRecord
	err := e.readTx(ctx, func(tx store.Tx) error {
		if _, err := tx.Calls().Get(ctx, scope, callID); err != nil {
			return err
		}
		var err error
		recs, err = tx.Reconciliations().List(ctx, scope, callID)
		return err
	})
	return recs, err
}

// checkEditedInput validates reviewer-edited arguments for a pending
// approval: canonical JSON, the tool's schema, the definition's policy
// deny rules and the pre-hooks (a hook deny cannot be approved around).
func (e *Engine) checkEditedInput(ctx context.Context, scope, callID string, input json.RawMessage) (json.RawMessage, error) {
	if len(input) > 256<<10 || !json.Valid(input) {
		return nil, schema.Errorf(schema.CodeInvalidInput, "edited arguments must be valid JSON (≤256 KiB)")
	}
	var v any
	_ = json.Unmarshal(input, &v)
	canon, _ := json.Marshal(v)
	var call store.CallRecord
	var run store.RunRecord
	if err := e.readTx(ctx, func(tx store.Tx) error {
		var err error
		if call, err = tx.Calls().Get(ctx, scope, callID); err != nil {
			return err
		}
		run, err = tx.Runs().Get(ctx, scope, call.RunID)
		return err
	}); err != nil {
		return nil, err
	}
	t, ok := e.toolFor(run.Definition, call.Name)
	if !ok {
		return nil, schema.Errorf(schema.CodeInvalidInput, "tool %q is not registered", call.Name)
	}
	spec := t.Spec()
	if err := tool.Validate(spec, canon); err != nil {
		return nil, schema.Errorf(schema.CodeInvalidInput, "edited arguments do not match the tool schema: %v", err)
	}
	sandboxed := run.Definition.Sandbox != "" && run.Definition.Sandbox != sandbox.ModeNone
	if policy.Evaluate(e.policyFor(run.Definition), spec, canon, policy.Env{Sandboxed: sandboxed, Unsandboxed: e.cfg.RequireSandbox}) == policy.DecisionDeny {
		return nil, schema.Errorf(schema.CodePolicyDenied, "the edited arguments are denied by the agent's policy")
	}
	if hr := e.hooksFor(run.Definition); hr != nil {
		if out := hr.Pre(withCallID(ctx, call.CallID), call.Name, canon, run.ID, run.TaskID, e.cfg.Workdir); out.Decision == hooks.DecDeny {
			return nil, schema.Errorf(schema.CodePolicyDenied, "the edited arguments are blocked by a hook: %s", clip.Bytes(out.Reason, 512))
		}
	}
	return canon, nil
}
