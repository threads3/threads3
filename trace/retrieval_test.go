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
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/trace"
)

// knowledge.trace events land on their tool span as detail.retrieval
// (design 19 M5).
func TestRetrievalTraceOnToolSpan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "knowledge_search", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	reg := tool.NewRegistry()
	_ = reg.Register(tool.Func(tool.Spec{Name: "knowledge_search", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			c.Emit("knowledge.trace", map[string]any{"call_id": c.CallID, "query": "退款", "mode": "hybrid"})
			return tool.TextResult("[1] …", false), nil
		}))
	e, err := runtime.New(ctx, runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Tools: reg, Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake", Tools: []string{"knowledge_search"},
		Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.WaitTerminal(ctx, ref.RunID); err != nil {
		t.Fatal(err)
	}
	tr, err := (&trace.Service{Engine: e}).Build(ctx, ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	for _, sp := range tr.Spans {
		if sp.Kind == "tool" && sp.CallID == "c1" {
			r, _ := sp.Detail["retrieval"].([]map[string]any)
			if len(r) != 1 || r[0]["query"] != "退款" || r[0]["call_id"] != nil {
				t.Fatalf("retrieval detail: %+v", sp.Detail)
			}
			return
		}
	}
	t.Fatalf("no tool span: %+v", tr.Spans)
}
