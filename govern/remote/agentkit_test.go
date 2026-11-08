package remote_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern/remote"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func TestAgentkitRemoteMiddleware(t *testing.T) {
	s := &svc{byHook: func(r *remote.Request) string {
		switch r.Hook {
		case remote.HookBeforeModel:
			return `{"append_system":"policy v1","remove_tools":["drop"]}`
		case remote.HookBeforeToolCall:
			return `{"verdict":"deny","reason":"no"}`
		case remote.HookAfterModel:
			return `{"replace_text":"rewritten"}`
		}
		return ""
	}}
	mw := (&remote.Middleware{Spec: remote.Spec{ID: "ext", Hooks: []string{remote.HookBeforeModel, remote.HookBeforeToolCall, remote.HookAfterModel},
		Scope: remote.DataScope{Messages: "last_turn", Tools: "names"}}, Call: s.call}).Agentkit()
	var ran int
	mk := func(name string) tool.Tool {
		return tool.Func(tool.Spec{Name: name, Version: "1", Effect: tool.EffectReadOnly, Description: name},
			func(context.Context, tool.Call) (tool.Result, error) { ran++; return tool.TextResult("ok", false), nil })
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "keep", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "orig"}}}},
	}})
	a, err := agentkit.New(fm, agentkit.WithTools(mk("keep"), mk("drop")), agentkit.WithMiddleware(mw))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(context.Background(), "t1", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	req := fm.Requests()[0]
	if !strings.Contains(req.System, "policy v1") || len(req.Tools) != 1 || req.Tools[0].Name != "keep" {
		t.Fatalf("request: %q %+v", req.System, req.Tools)
	}
	if ran != 0 || res.Text() != "rewritten" {
		t.Fatalf("ran=%d text=%q", ran, res.Text())
	}
	if got := agentkit.HooksOf(mw); strings.Join(got, ",") != "wrap_model_call,wrap_tool_call" {
		t.Fatalf("hooks %v", got)
	}
}
