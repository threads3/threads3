package runtime_test

// Reconciliation (§10): five resolution actions, aliases, audit rows,
// request-id dedup, RunView history.

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// recoverableTool is a tool.Tool + tool.RecoverableTool with a scripted
// Reconcile outcome; knownFn (if set) can change the outcome over time
// (recovery queries before the manual requery).
type recoverableTool struct {
	inner    tool.Tool
	reResult tool.Result
	known    bool
	knownFn  func() bool
	queries  atomic.Int32
}

func (r *recoverableTool) Spec() tool.Spec { return r.inner.Spec() }
func (r *recoverableTool) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	return r.inner.Execute(ctx, c)
}
func (r *recoverableTool) Reconcile(ctx context.Context, c tool.Call) (tool.Result, bool, error) {
	r.queries.Add(1)
	if r.knownFn != nil {
		return r.reResult, r.knownFn(), nil
	}
	return r.reResult, r.known, nil
}

// crashOn crashes an engine mid-dispatch of the "wt" call and reopens
// it, returning the engine parked in waiting(reconcile) plus the run/call
// ids. wt must be registered under the name "wt".
func crashOn(t *testing.T, wt tool.Tool, started <-chan struct{}) (*runtime.Engine, string, string) {
	t.Helper()
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{
			ID: "m1", Role: schema.RoleAssistant,
			Content: []schema.Block{
				{Type: schema.BlockToolUse, ToolCallID: "w1",
					ToolName: "wt", Input: json.RawMessage(`{}`)}},
			StopReason: schema.StopToolUse}},
		{Message: textMsg("final")},
	}})
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models:  map[string]model.Model{"fake": fm},
		Tools:   regWith(t, wt),
		Workdir: t.TempDir(), Retry: fastRetry(),
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new1: %v", err)
	}
	def := autoDef("wt")
	ref, err := e1.Submit(context.Background(), runtime.SubmitRequest{
		Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("wt never dispatched")
	}
	e1.Close()

	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new2: %v", err)
	}
	v, err := e2.Wait(waitCtx(t), ref.RunID)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if v.Record.Status != store.RunWaiting || v.Record.WaitReason != store.WaitReconcile {
		t.Fatalf("run = %s/%s, want waiting/reconcile",
			v.Record.Status, v.Record.WaitReason)
	}
	var call *store.CallRecord
	for i := range v.Calls {
		if v.Calls[i].CallID == "w1" {
			call = &v.Calls[i]
		}
	}
	if call == nil || call.Status != store.CallUnknown {
		t.Fatalf("w1 = %+v, want unknown", call)
	}
	return e2, ref.RunID, "w1"
}

// unknownCall crashes a plain (non-recoverable) blocking write tool.
func unknownCall(t *testing.T) (*runtime.Engine, string, string) {
	t.Helper()
	started := make(chan struct{}, 1)
	block := funcTool("wt", tool.EffectWorkspaceWrite,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			started <- struct{}{}
			<-ctx.Done()
			return tool.Result{}, ctx.Err()
		})
	return crashOn(t, block, started)
}

func resolve(t *testing.T, e *runtime.Engine, res runtime.Resolution) store.ReconciliationRecord {
	t.Helper()
	rec, err := e.ResolveOperation(context.Background(), res)
	if err != nil {
		t.Fatalf("resolve %s: %v", res.Action, err)
	}
	return rec
}

func callStatus(t *testing.T, e *runtime.Engine, runID, callID string) (string, *store.CallRecord) {
	t.Helper()
	v, err := e.Get(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	for i := range v.Calls {
		if v.Calls[i].CallID == callID {
			return v.Calls[i].Status, &v.Calls[i]
		}
	}
	t.Fatalf("call %s missing", callID)
	return "", nil
}

// TestResolveActions covers state transitions + audit rows for all five
// actions (each on a fresh crashed call).
func TestResolveActions(t *testing.T) {
	t.Run("confirm_applied", func(t *testing.T) {
		e, runID, callID := unknownCall(t)
		defer e.Close()
		rec := resolve(t, e, runtime.Resolution{
			CallID: callID, Action: runtime.ResolveConfirmApplied,
			Note: "user saw the write", Actor: "alice"})
		if rec.Action != runtime.ResolveConfirmApplied ||
			rec.Source != store.SourceUserAsserted || rec.Actor != "alice" {
			t.Fatalf("audit row: %+v", rec)
		}
		st, c := callStatus(t, e, runID, callID)
		if st != store.CallSucceeded || c.Result == nil {
			t.Fatalf("call = %s %+v", st, c.Result)
		}
		if c.Result.Content[0].Text != "[user_asserted] user saw the write" {
			t.Fatalf("result text: %v", c.Result.Content[0].Text)
		}
		if c.Note != store.SourceUserAsserted {
			t.Fatalf("note = %q", c.Note)
		}
		mustTerminal(t, e, runID, store.RunSucceeded)
	})

	t.Run("confirm_applied_requires_note", func(t *testing.T) {
		e, _, callID := unknownCall(t)
		defer e.Close()
		_, err := e.ResolveOperation(context.Background(), runtime.Resolution{
			CallID: callID, Action: runtime.ResolveConfirmApplied})
		if schema.CodeOf(err) != schema.CodeInvalidInput {
			t.Fatalf("missing note: %v", err)
		}
	})

	t.Run("confirm_not_applied_reexecutes", func(t *testing.T) {
		e, runID, callID := unknownCall(t)
		defer e.Close()
		resolve(t, e, runtime.Resolution{
			CallID: callID, Action: runtime.ResolveConfirmNotApplied,
			Note: "nothing was written"})
		st, _ := callStatus(t, e, runID, callID)
		// Re-executed: either back to prepared->executing->done. The
		// blocking tool now runs to ctx cancellation? No — on reopen the
		// tool still blocks. Accept prepared (dispatching starts async).
		if st != store.CallPrepared && st != store.CallDispatching &&
			st != store.CallSucceeded {
			t.Fatalf("call status = %s", st)
		}
	})

	t.Run("authorize_retry_requires_risk", func(t *testing.T) {
		e, _, callID := unknownCall(t)
		defer e.Close()
		_, err := e.ResolveOperation(context.Background(), runtime.Resolution{
			CallID: callID, Action: runtime.ResolveAuthorizeRetry})
		if schema.CodeOf(err) != schema.CodeInvalidInput {
			t.Fatalf("missing risk: %v", err)
		}
		resolve(t, e, runtime.Resolution{
			CallID: callID, Action: runtime.ResolveAuthorizeRetry,
			RiskAcknowledged: true})
	})

	t.Run("abandon", func(t *testing.T) {
		e, runID, callID := unknownCall(t)
		defer e.Close()
		resolve(t, e, runtime.Resolution{
			CallID: callID, Action: runtime.ResolveAbandon})
		st, c := callStatus(t, e, runID, callID)
		if st != store.CallFailed || c.Result == nil || !c.Result.IsError ||
			c.Result.Content[0].Text != "operation abandoned by user; effect unknown" {
			t.Fatalf("call = %s %+v", st, c.Result)
		}
		mustTerminal(t, e, runID, store.RunSucceeded)
	})

	t.Run("aliases", func(t *testing.T) {
		e, _, callID := unknownCall(t)
		defer e.Close()
		// retry → authorize_retry needs risk_acknowledged.
		_, err := e.ResolveOperation(context.Background(), runtime.Resolution{
			CallID: callID, Action: "retry"})
		if schema.CodeOf(err) != schema.CodeInvalidInput {
			t.Fatalf("alias retry w/o risk: %v", err)
		}
		rec := resolve(t, e, runtime.Resolution{
			CallID: callID, Action: "retry", RiskAcknowledged: true})
		if rec.Action != runtime.ResolveAuthorizeRetry {
			t.Fatalf("alias stored action = %q", rec.Action)
		}
	})

	t.Run("unknown_action", func(t *testing.T) {
		e, _, callID := unknownCall(t)
		defer e.Close()
		_, err := e.ResolveOperation(context.Background(), runtime.Resolution{
			CallID: callID, Action: "bogus"})
		if schema.CodeOf(err) != schema.CodeInvalidInput {
			t.Fatalf("bogus: %v", err)
		}
	})
}

// TestResolveRequestIDDedup: same request_id returns the original row
// and does not re-apply the transition.
func TestResolveRequestIDDedup(t *testing.T) {
	e, runID, callID := unknownCall(t)
	defer e.Close()
	first := resolve(t, e, runtime.Resolution{
		CallID: callID, Action: runtime.ResolveAbandon, RequestID: "r1"})
	second, err := e.ResolveOperation(context.Background(), runtime.Resolution{
		CallID: callID, Action: runtime.ResolveAuthorizeRetry,
		RiskAcknowledged: true, RequestID: "r1"})
	if err != nil {
		t.Fatalf("dedup: %v", err)
	}
	if second.Seq != first.Seq || second.Action != first.Action {
		t.Fatalf("dedup returned %+v, want original %+v", second, first)
	}
	// Two different request ids on an already-resolved call → the second
	// hits state_conflict (call no longer unknown).
	_, err = e.ResolveOperation(context.Background(), runtime.Resolution{
		CallID: callID, Action: runtime.ResolveAbandon, RequestID: "r2"})
	if schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("second resolution: %v", err)
	}
	recs, err := e.Reconciliations(context.Background(), callID)
	if err != nil || len(recs) != 1 {
		t.Fatalf("audit rows: %v %v", err, recs)
	}
	_ = runID
}

// TestResolveRequery covers known/unknown RecoverableTool outcomes.
func TestResolveRequery(t *testing.T) {
	t.Run("capability_missing", func(t *testing.T) {
		e, _, callID := unknownCall(t) // wt is not recoverable
		defer e.Close()
		_, err := e.ResolveOperation(context.Background(), runtime.Resolution{
			CallID: callID, Action: runtime.ResolveRequery})
		if schema.CodeOf(err) != schema.CodeCapabilityMissing {
			t.Fatalf("requery non-recoverable: %v", err)
		}
	})

	t.Run("known", func(t *testing.T) {
		started := make(chan struct{}, 1)
		var crashed atomic.Bool
		rt := &recoverableTool{
			inner: funcTool("wt", tool.EffectExternalWrite,
				func(ctx context.Context, c tool.Call) (tool.Result, error) {
					started <- struct{}{}
					<-ctx.Done()
					return tool.Result{}, ctx.Err()
				}),
			reResult: tool.TextResult("applied remotely", false),
			// During crash recovery the provider can't confirm yet; the
			// manual requery later can.
			knownFn: func() bool { return crashed.Load() },
		}
		e, runID, callID := crashOn(t, rt, started)
		defer e.Close()
		crashed.Store(true)
		resolve(t, e, runtime.Resolution{
			CallID: callID, Action: runtime.ResolveRequery})
		st, c := callStatus(t, e, runID, callID)
		if st != store.CallSucceeded || c.Result == nil ||
			c.Result.Content[0].Text != "applied remotely" {
			t.Fatalf("call = %s %+v", st, c.Result)
		}
		if c.Note != store.SourceProviderObserved {
			t.Fatalf("note = %q", c.Note)
		}
		if rt.queries.Load() != 2 { // once at recovery, once at requery
			t.Fatalf("reconcile calls = %d", rt.queries.Load())
		}
		mustTerminal(t, e, runID, store.RunSucceeded)
	})

	t.Run("still_unknown_then_abandon", func(t *testing.T) {
		started := make(chan struct{}, 1)
		rt := &recoverableTool{
			inner: funcTool("wt", tool.EffectExternalWrite,
				func(ctx context.Context, c tool.Call) (tool.Result, error) {
					started <- struct{}{}
					<-ctx.Done()
					return tool.Result{}, ctx.Err()
				}),
			known: false,
		}
		e, runID, callID := crashOn(t, rt, started)
		defer e.Close()
		resolve(t, e, runtime.Resolution{
			CallID: callID, Action: runtime.ResolveRequery})
		st, _ := callStatus(t, e, runID, callID)
		if st != store.CallUnknown {
			t.Fatalf("call = %s, want still unknown", st)
		}
		// Audit row records the query.
		recs, _ := e.Reconciliations(context.Background(), callID)
		if len(recs) != 1 || recs[0].Action != runtime.ResolveRequery ||
			recs[0].Source != store.SourceProviderObserved {
			t.Fatalf("audit: %+v", recs)
		}
		// A follow-up resolution still works.
		resolve(t, e, runtime.Resolution{
			CallID: callID, Action: runtime.ResolveAbandon})
		mustTerminal(t, e, runID, store.RunSucceeded)
	})
}

// TestResolveRunViewHistory: audit rows surface on RunView and a
// tool.reconciled event is emitted.
func TestResolveRunViewHistory(t *testing.T) {
	e, runID, callID := unknownCall(t)
	defer e.Close()
	resolve(t, e, runtime.Resolution{
		CallID: callID, Action: runtime.ResolveAbandon,
		Note: "gone", Actor: "bob"})
	v, err := e.Get(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	recs := v.Reconciliations[callID]
	if len(recs) != 1 || recs[0].Action != runtime.ResolveAbandon ||
		recs[0].Actor != "bob" {
		t.Fatalf("view history: %+v", recs)
	}
	evs, err := e.ReadEvents(context.Background(), runID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, ev := range evs {
		if ev.Type == schema.EventToolReconciled {
			found = true
		}
	}
	if !found {
		t.Fatal("no tool.reconciled event")
	}
	mustTerminal(t, e, runID, store.RunSucceeded)
}
