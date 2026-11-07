package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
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

// mutableClock is an injectable clock tests can advance.
type mutableClock struct{ ns atomic.Int64 }

func newClock() *mutableClock {
	c := &mutableClock{}
	c.ns.Store(time.Now().UnixNano())
	return c
}

func (c *mutableClock) now() time.Time { return time.Unix(0, c.ns.Load()) }
func (c *mutableClock) advance(d time.Duration) {
	c.ns.Add(int64(d))
}

func newClockEngine(t *testing.T, clk *mutableClock, fm *fake.Model, reg *tool.Registry) *runtime.Engine {
	t.Helper()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  reg, Workdir: t.TempDir(),
		Retry: fastRetry(), Clock: clk.now,
	})
	if err != nil {
		t.Fatalf("runtime.New: %v", err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// waitFor polls fn until it holds or the deadline passes.
func waitFor(t *testing.T, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestApprovalExpirySweep: a pending approval past its TTL is swept to
// expired, the call is denied with "approval expired", and the run
// continues to completion.
func TestApprovalExpirySweep(t *testing.T) {
	clk := newClock()
	gate := funcTool("gate", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("should not run", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "gate", json.RawMessage(`{"cmd":"rm"}`))},
		{Message: textMsg("finished anyway")},
	}})
	e := newClockEngine(t, clk, fm, regWith(t, gate))

	d := suggestDef("gate")
	d.Policy.ApprovalTTL = time.Minute
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: d, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	// Wait for the approval to be pending.
	waitFor(t, "waiting(approval)", func() bool {
		v, err := e.Get(context.Background(), ref.RunID)
		return err == nil && len(v.Pending) == 1
	})
	v, _ := e.Get(context.Background(), ref.RunID)
	pend := v.Pending[0]
	if pend.Name != "gate" || pend.ArgsHash == "" || pend.ExpiresAt == nil {
		t.Fatalf("pending view = %+v", pend)
	}
	if string(pend.Input) != `{"cmd":"rm"}` {
		t.Fatalf("pending input = %s", pend.Input)
	}

	// Advance past the TTL; the scheduler sweep expires the approval.
	clk.advance(2 * time.Minute)
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)

	// The call was denied with the expiry text; the run then finished.
	v2, _ := e.Get(context.Background(), ref.RunID)
	var gateCall *store.CallRecord
	for i := range v2.Calls {
		if v2.Calls[i].CallID == pend.CallID {
			gateCall = &v2.Calls[i]
		}
	}
	if gateCall == nil || gateCall.Status != store.CallDenied {
		t.Fatalf("call = %+v", gateCall)
	}
	text := ""
	for _, b := range gateCall.Result.Content {
		text += b.Text
	}
	if !strings.HasPrefix(text, "nobody approved this call") {
		t.Fatalf("call result = %q", text)
	}
	// approval.resolved carried decision=expired.
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 1000)
	found := false
	for _, ev := range evs {
		if ev.Type != schema.EventApprovalResolved {
			continue
		}
		var d struct {
			Decision string `json:"decision"`
		}
		json.Unmarshal(ev.Data, &d)
		if d.Decision == store.ApprovalExpired {
			found = true
		}
	}
	if !found {
		t.Fatal("no approval.resolved with decision=expired")
	}
	if rec.Status != store.RunSucceeded {
		t.Fatalf("status = %s", rec.Status)
	}
}

// TestDecideAfterExpiry: Decide on an expired approval conflicts, and a
// wrong ExpectedArgsHash also conflicts.
func TestDecideAfterExpiry(t *testing.T) {
	clk := newClock()
	gate := funcTool("gate", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("ok", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "gate", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}})
	e := newClockEngine(t, clk, fm, regWith(t, gate))

	d := suggestDef("gate")
	d.Policy.ApprovalTTL = time.Minute
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: d, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	waitFor(t, "pending approval", func() bool {
		v, err := e.Get(context.Background(), ref.RunID)
		return err == nil && len(v.Pending) == 1
	})
	v, _ := e.Get(context.Background(), ref.RunID)
	pend := v.Pending[0]

	// Wrong args hash → conflict.
	err = e.Decide(context.Background(), runtime.Decision{
		CallID: pend.CallID, Approve: true, ExpectedArgsHash: "bogus"})
	if schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("args-hash decide err = %v", err)
	}

	// Advance past TTL → Decide must conflict with "expired".
	clk.advance(2 * time.Minute)
	err = e.Decide(context.Background(), runtime.Decision{
		CallID: pend.CallID, Approve: true, ExpectedArgsHash: pend.ArgsHash})
	if schema.CodeOf(err) != schema.CodeStateConflict ||
		!strings.Contains(err.Error(), "expired") {
		t.Fatalf("expired decide err = %v", err)
	}
}

// TestDecideArgsHashOK: a correct ExpectedArgsHash passes.
func TestDecideArgsHashOK(t *testing.T) {
	gate := funcTool("gate", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("ok", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "gate", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t, gate))
	d := suggestDef("gate")
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: d, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	waitFor(t, "pending approval", func() bool {
		v, err := e.Get(context.Background(), ref.RunID)
		return err == nil && len(v.Pending) == 1
	})
	v, _ := e.Get(context.Background(), ref.RunID)
	pend := v.Pending[0]
	if err := e.Decide(context.Background(), runtime.Decision{
		CallID: pend.CallID, Approve: true, Actor: "test",
		ExpectedArgsHash: pend.ArgsHash}); err != nil {
		t.Fatalf("decide: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
}
