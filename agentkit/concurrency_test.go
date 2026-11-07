package agentkit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// echoModel answers "echo: <last user text>" and records its peak
// concurrency.
type echoModel struct{ running, peak atomic.Int32 }

func (m *echoModel) Info() model.Info                 { return model.Info{Provider: "test", Model: "echo"} }
func (m *echoModel) Capabilities() model.Capabilities { return model.Capabilities{Tools: true} }

func (m *echoModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	n := m.running.Add(1)
	for p := m.peak.Load(); n > p && !m.peak.CompareAndSwap(p, n); p = m.peak.Load() {
	}
	time.Sleep(10 * time.Millisecond)
	m.running.Add(-1)
	last := req.Messages[len(req.Messages)-1]
	msg := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: "echo: " + agentkit.TextOf(last)}}}
	return &oneShot{ev: model.StreamEvent{Type: model.EventMessageDone, Message: msg}}, nil
}

type oneShot struct {
	ev   model.StreamEvent
	done bool
}

func (s *oneShot) Recv() (model.StreamEvent, error) {
	if s.done {
		return model.StreamEvent{}, io.EOF
	}
	s.done = true
	return s.ev, nil
}
func (s *oneShot) Close() error { return nil }

func TestBatchKeepsOrderAndBoundsConcurrency(t *testing.T) {
	m := &echoModel{}
	a, err := agentkit.New(m)
	if err != nil {
		t.Fatal(err)
	}
	var inputs []agentkit.Input
	for i := range 8 {
		inputs = append(inputs, agentkit.Prompt(fmt.Sprint("q", i)))
	}
	results := a.Batch(ctx, inputs, 3)
	for i, r := range results {
		if r.Err != nil || r.Result.Text() != fmt.Sprint("echo: q", i) {
			t.Fatalf("result %d = %q, %v", i, r.Result.Text(), r.Err)
		}
	}
	if p := m.peak.Load(); p > 3 || p < 2 {
		t.Fatalf("peak = %d, want 2..3", p)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	for _, r := range a.Batch(cctx, inputs[:2], 1) {
		if r.Err == nil {
			t.Fatal("cancelled batch item succeeded")
		}
	}
}

func TestMaxParallelTools(t *testing.T) {
	var running, peak atomic.Int32
	slow := tool.Func(tool.Spec{Name: "slow", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			n := running.Add(1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			time.Sleep(10 * time.Millisecond)
			running.Add(-1)
			return tool.TextResult("ok", false), nil
		})
	var cs [][3]string
	for i := range 6 {
		cs = append(cs, [3]string{fmt.Sprint("c", i), "slow", `{}`})
	}
	m := fake.New(fake.Config{Steps: []fake.Step{calls(cs...), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(slow), agentkit.WithMaxParallelTools(2))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil || res.Text() != "done" || len(res.Messages[2].Content) != 6 {
		t.Fatalf("%q %v", res.Text(), err)
	}
	if p := peak.Load(); p != 2 {
		t.Fatalf("peak = %d, want 2", p)
	}
}
