package trace_test

import (
	"context"
	"encoding/json"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern/remote"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	pbuilder "github.com/threads3/platform/builder"
	"github.com/threads3/platform/trace"
)

// The trace graph carries the run's persisted middleware chain and the
// kernel facts from its stored definition — never the current draft.
func TestFlowGraphFromRun(t *testing.T) {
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

	guard, _ := json.Marshal(hooks.Policy{Rules: []hooks.Rule{
		{Event: "pre", Action: "deny"}, {Event: "pre", Action: "ask"}, {Event: "post", Action: "redact"},
		{Event: "post", Action: "truncate", Disabled: true},
	}})
	def := agent.Definition{
		Name: "a", Model: "fake", Tools: []string{"bash", "web_fetch"},
		FallbackModels: []string{"fake2"},
		Policy: policy.Config{Mode: policy.ModeSuggest, Rules: []policy.Rule{
			{Tool: "bash", Decision: policy.DecisionAsk},
			{Tool: "web_fetch:new_domain", Decision: policy.DecisionAllow},
			{Tool: "web_search:query", Decision: policy.DecisionAllow},
		}},
		Budget:     agent.Budget{MaxTurns: 10},
		Sandbox:    sandbox.ModeReadOnly,
		Extensions: map[string]json.RawMessage{pbuilder.ExtHooks: guard},
	}
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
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
	g := tr.Graph
	if g == nil {
		t.Fatal("no graph")
	}
	if g.Digest == "" {
		t.Error("chain digest missing")
	}
	if !slices.ContainsFunc(g.Chain, func(c runtime.ChainEntry) bool { return c.Name == "inert" }) {
		t.Errorf("chain %v lacks the inert middleware", g.Chain)
	}
	if len(g.Warnings) == 0 {
		t.Error("inert middleware should produce a lint warning")
	}
	if g.PolicyMode != "suggest" || !slices.Equal(g.AlwaysAsk, []string{"bash"}) {
		t.Errorf("policy mode=%q ask=%v", g.PolicyMode, g.AlwaysAsk)
	}
	if g.WebAccess != "any" {
		t.Errorf("web_access %q, want any", g.WebAccess)
	}
	if g.GuardPre != 2 || g.GuardPost != 1 {
		t.Errorf("guard rules pre=%d post=%d", g.GuardPre, g.GuardPost)
	}
	if g.MaxTurns != 10 || g.Fallbacks != 1 || g.Sandbox != "read-only" || !slices.Equal(g.Tools, []string{"bash", "web_fetch"}) {
		t.Errorf("definition facts: %+v", g)
	}
}
