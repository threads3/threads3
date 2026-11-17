package trace_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/trace"
)

// A run blocked on an approval shows a waiting approval span (the waterfall
// and the run graph mark where it stopped); once decided, the one span
// carries the decision.
func TestPendingApprovalIsAWaitingSpan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "deploy", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	reg := tool.NewRegistry()
	if err := reg.Register(tool.Func(tool.Spec{Name: "deploy", Version: "1", Effect: tool.EffectExec, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil })); err != nil {
		t.Fatal(err)
	}
	e, err := runtime.New(ctx, runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Tools: reg, Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake", Tools: []string{"deploy"},
		Policy: policy.Config{Mode: policy.ModeSuggest}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	for {
		v, err := e.Get(ctx, ref.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if len(v.Pending) > 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("run never asked for approval")
		}
		time.Sleep(20 * time.Millisecond)
	}
	svc := &trace.Service{Engine: e}
	approvals := func() []trace.Span {
		tr, err := svc.Build(ctx, ref.RunID)
		if err != nil {
			t.Fatal(err)
		}
		var out []trace.Span
		for _, sp := range tr.Spans {
			if sp.Kind == "approval" {
				out = append(out, sp)
			}
		}
		return out
	}
	if got := approvals(); len(got) != 1 || got[0].Status != "waiting" || got[0].CallID != "c1" || got[0].Name != "deploy" {
		t.Fatalf("pending approval spans: %+v", got)
	}
	if err := e.Decide(ctx, runtime.Decision{CallID: "c1", Approve: true}); err != nil {
		t.Fatal(err)
	}
	if v, err := e.WaitTerminal(ctx, ref.RunID); err != nil || v.Record.Status != store.RunSucceeded {
		t.Fatalf("run: %v %+v", err, v.Record)
	}
	if got := approvals(); len(got) != 1 || got[0].Status == "waiting" {
		t.Fatalf("decided approval spans: %+v", got)
	}
}
