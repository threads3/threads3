package govern_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/integrations/model/fake"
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
