package trace_test

import (
	"context"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern/remote"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/trace"
)

// A chain warning (an inert middleware) shows on the run's first model span.
func TestChainWarningsOnFirstModelSpan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant,
		StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}}}})
	e, err := runtime.New(ctx, runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Workdir: t.TempDir(), AgentMiddleware: []agentkit.Middleware{(&remote.Middleware{Spec: remote.Spec{ID: "inert"}}).Agentkit()},
		Retry: model.RetryConfig{MaxAttempts: 1}})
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
	for _, sp := range tr.Spans {
		if sp.Kind != "model" {
			continue
		}
		notes, _ := sp.Detail["middleware"].([]map[string]any)
		for _, n := range notes {
			if note, _ := n["note"].(string); n["hook"] == "chain_lint" && strings.Contains(note, `"inert"`) {
				return
			}
		}
		t.Fatalf("first model span notes %v", notes)
	}
	t.Fatalf("no model span in %+v", tr.Spans)
}
