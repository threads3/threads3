package trace_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/trace"
)

// Middleware timing is a diagnostic note on the model span, not a step of
// its own (it used to show as a "timing · engine" row and count as a hook).
func TestMiddlewareTimingIsAModelNoteNotAStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant,
		StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}}}})
	slow := agentkit.BeforeModel("slow", func(context.Context, *agentkit.Context) error {
		time.Sleep(3 * time.Millisecond)
		return nil
	})
	e, err := runtime.New(ctx, runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Workdir: t.TempDir(), AgentMiddleware: []agentkit.Middleware{slow}, Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake",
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
	var timingNote bool
	for _, sp := range tr.Spans {
		if sp.Kind == "hook" && sp.Detail["hook"] == "timing" {
			t.Fatalf("timing became a step: %+v", sp)
		}
		if sp.Kind == "model" {
			notes, _ := sp.Detail["middleware"].([]map[string]any)
			for _, n := range notes {
				timingNote = timingNote || n["hook"] == "timing"
			}
		}
	}
	if !timingNote {
		t.Fatalf("no timing note on the model span: %+v", tr.Spans)
	}
	if tr.HookCalls != 0 {
		t.Fatalf("hook_calls = %d, want 0 (timing is not a hook step)", tr.HookCalls)
	}
}

// A run that fails before any step still says why.
func TestFailedRunCarriesItsError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{{Err: schema.Errorf(schema.CodeInvalidInput, "model refused the request")}}})
	e, err := runtime.New(ctx, runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake",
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
	if raw, _ := json.Marshal(tr); !strings.Contains(string(raw), `"spans":[]`) {
		t.Fatalf("spans must encode as [] (not null): %s", raw)
	}
	if tr.Status != "failed" || tr.Error == nil || tr.Error.Code != string(schema.CodeInvalidInput) || tr.Error.Message == "" {
		t.Fatalf("trace error: status=%s %+v", tr.Status, tr.Error)
	}
}
