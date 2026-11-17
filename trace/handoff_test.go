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

// Design 22 F4: a run.handoff shows as a handoff point on both runs,
// each linking to the other.
func TestHandoffIsASpanOnBothRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "h1", ToolName: "handoff", Input: json.RawMessage(`{"agent":"billing","message":"refund"}`)}}}},
		{Message: &schema.Message{ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "billing answer"}}}},
	}})
	full := policy.Config{Mode: policy.ModeFullAuto}
	e, err := runtime.New(ctx, runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1},
		SubAgents: map[string]agent.Definition{"billing": {Name: "billing", Model: "fake", Policy: full}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "front", Model: "fake", Handoffs: []string{"billing"}, Policy: full},
		Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.WaitTerminal(ctx, ref.RunID); err != nil {
		t.Fatal(err)
	}
	var next string
	for next == "" {
		runs, _ := e.RunsOfTask(ctx, ref.TaskID)
		for _, r := range runs {
			if r.ID != ref.RunID && store.TerminalRun(r.Status) {
				next = r.ID
			}
		}
		if ctx.Err() != nil {
			t.Fatal("no billing run")
		}
		time.Sleep(20 * time.Millisecond)
	}
	svc := &trace.Service{Engine: e}
	handoff := func(runID string) trace.Span {
		tr, err := svc.Build(ctx, runID)
		if err != nil {
			t.Fatal(err)
		}
		for _, sp := range tr.Spans {
			if sp.Kind == "handoff" {
				return sp
			}
		}
		t.Fatalf("no handoff span in %s: %+v", runID, tr.Spans)
		return trace.Span{}
	}
	if sp := handoff(ref.RunID); sp.Name != "交接给 billing" || sp.RunID != next || sp.Detail["direction"] != "out" {
		t.Fatalf("source span: %+v", sp)
	}
	if sp := handoff(next); sp.RunID != ref.RunID || sp.Detail["direction"] != "in" {
		t.Fatalf("target span: %+v", sp)
	}
}
