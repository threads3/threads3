package runtime_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// turnGate blocks chosen Stream calls on channels so a test can change
// the tool registry between turns.
type turnGate struct {
	inner *fake.Model
	gates map[int]chan struct{}
	n     atomic.Int32
}

func (g *turnGate) Info() model.Info                 { return g.inner.Info() }
func (g *turnGate) Capabilities() model.Capabilities { return g.inner.Capabilities() }
func (g *turnGate) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	if ch := g.gates[int(g.n.Add(1))]; ch != nil {
		<-ch
	}
	return g.inner.Stream(ctx, req)
}

// A tool registered while a run is in flight is offered at the next turn;
// a removed tool fails later calls with a clean error result (no panic).
func TestPutAndRemoveToolAtRunTime(t *testing.T) {
	st := testStore(t)
	reg := regWith(t)
	gate2, gate3 := make(chan struct{}), make(chan struct{})
	m := &turnGate{inner: fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "dyn_tool", json.RawMessage(`{"x":1}`))},
		{Message: toolMsg("c2", "dyn_tool", json.RawMessage(`{"x":2}`))},
		{Message: toolMsg("c3", "dyn_tool", json.RawMessage(`{"x":3}`))},
		{Message: textMsg("done")},
	}}), gates: map[int]chan struct{}{2: gate2, 3: gate3}}
	e := newEngine(t, st, m, reg)
	def := autoDef("dyn_tool")
	ref, err := e.Submit(waitCtx(t), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	// c1 lands before registration: a failed unknown-tool result, run continues.
	waitFor(t, "c1 failed", func() bool {
		v, _ := e.Get(waitCtx(t), ref.RunID)
		return len(v.Calls) == 1 && v.Calls[0].Status == store.CallFailed
	})
	v, _ := e.Get(waitCtx(t), ref.RunID)
	if !v.Calls[0].Result.IsError {
		t.Fatalf("c1 result: %+v", v.Calls[0].Result)
	}
	// Put mid-run: the identical next call succeeds.
	if err := e.Tools().Put(funcTool("dyn_tool", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("ok", false), nil
	})); err != nil {
		t.Fatal(err)
	}
	close(gate2)
	waitFor(t, "c2 succeeded", func() bool {
		v, _ := e.Get(waitCtx(t), ref.RunID)
		return len(v.Calls) == 2 && v.Calls[1].Status == store.CallSucceeded
	})
	// Remove: the next call fails cleanly again; the run still finishes.
	if !e.Tools().Remove("dyn_tool") {
		t.Fatal("Remove did not report the tool")
	}
	close(gate3)
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ = e.Get(waitCtx(t), ref.RunID)
	if len(v.Calls) != 3 || v.Calls[2].Status != store.CallFailed {
		t.Fatalf("calls: %+v", v.Calls)
	}
}
