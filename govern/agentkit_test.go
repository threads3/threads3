package govern_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// A declarative governance config runs unchanged on an agentkit agent.
func TestGovernConfigRunsOnAgentkit(t *testing.T) {
	cfg, err := govern.Parse([]byte(`{"tool_limit": {"per_run": {"lookup": 1}}, "model_limit": {"per_task": 5}}`))
	if err != nil {
		t.Fatal(err)
	}
	chain := cfg.Build(govern.BuildEnv{})
	lookup := tool.Func(tool.Spec{Name: "lookup", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("found", false), nil })
	two := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
		{Type: schema.BlockToolUse, ToolCallID: "a", ToolName: "lookup", Input: json.RawMessage(`{}`)},
		{Type: schema.BlockToolUse, ToolCallID: "b", ToolName: "lookup", Input: json.RawMessage(`{}`)},
	}}
	done := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: two}, {Message: done}}})
	a, err := agentkit.New(m, agentkit.WithTools(lookup),
		agentkit.WithMiddleware(runtime.AsAgentkit(runtime.Grant(govern.PermsTenant, chain...), runtime.AgentkitOptions{Scope: "tenant"})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(context.Background(), "", agentkit.Prompt("look twice"))
	if err != nil || res.Text() != "ok" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	results := res.Messages[2].Content
	if len(results) != 2 || results[0].IsError || !results[1].IsError ||
		!strings.Contains(agentkit.TextOf(schema.Message{Content: results[1].Content}), "limit") {
		t.Fatalf("tool_limit not enforced: %+v", results)
	}
}

// Every catalog built-in has an agentkit counterpart, and a restricted
// tier undoes what it does not grant.
func TestBuildAgentkitCoversCatalog(t *testing.T) {
	cfg, err := govern.Parse([]byte(`{
		"tool_limit": {"per_run": {"*": 2}}, "tool_retry": {}, "clear_tool_results": {}, "tool_selector": {},
		"tool_search": {}, "model_limit": {"per_task": 5}, "keyword_reply": {"rules": [{"pattern": "hours", "reply": "9-17"}]},
		"reply_redact": {"rules": [{"pattern": "x"}]}, "pii": {}, "reply_check": {"rules": [{"pattern": "a", "must": "match"}]},
		"rubric": {"criteria": ["c"]}, "truncate_args": {}, "compact_tool": {}, "unsupported_content": {"enabled": true},
		"run_notify": {"url": "https://example.invalid/hook"}}`))
	if err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{})
	env := govern.BuildEnv{ResolveModel: func(string) (model.Model, error) { return m, nil },
		Notify: func(context.Context, string, runtime.AgentResult) error { return nil }}
	got := map[string]bool{}
	for _, mw := range cfg.BuildAgentkit(env) {
		got[mw.Name()] = true
	}
	alias := map[string]string{"tool_limit": "tool_call_limit", "clear_tool_results": "context_editing", "model_limit": "model_call_limit"}
	for _, e := range govern.Catalog() {
		name := e.Key
		if a, ok := alias[name]; ok {
			name = a
		}
		if !got[name] {
			t.Errorf("catalog entry %s has no agentkit middleware (got %v)", e.Key, got)
		}
	}
	env.Permissions = govern.PermsNone
	restricted := cfg.BuildAgentkit(env)
	ka, _ := agentkit.New(fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant,
		Content: []schema.Block{{Type: schema.BlockText, Text: "from model, a"}}}}}}), agentkit.WithMiddleware(restricted[0]))
	if got, err := ka.Run(context.Background(), "opening hours?"); err != nil || got != "from model, a" {
		t.Fatalf("keyword_reply without finish_run: %q %v", got, err)
	}
}
