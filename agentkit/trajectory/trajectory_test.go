package trajectory_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/trajectory"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func call(name, args string) trajectory.Call {
	return trajectory.Call{Name: name, Args: json.RawMessage(args)}
}

func TestMatchModes(t *testing.T) {
	actual := []trajectory.Call{call("search", `{"q":"oslo","n":3}`), call("weather", `{"city":"Oslo"}`)}
	for _, tc := range []struct {
		mode     trajectory.Mode
		expected []trajectory.Call
		ok       bool
	}{
		{trajectory.Strict, []trajectory.Call{call("search", `{"q":"oslo"}`), {Name: "weather"}}, true},
		{trajectory.Strict, []trajectory.Call{{Name: "weather"}, {Name: "search"}}, false},
		{trajectory.Unordered, []trajectory.Call{{Name: "weather"}, {Name: "search"}}, true},
		{trajectory.Superset, []trajectory.Call{call("weather", `{"city":"Oslo"}`)}, true},
		{trajectory.Superset, []trajectory.Call{call("weather", `{"city":"Rome"}`)}, false},
		{trajectory.Subset, []trajectory.Call{{Name: "search"}, {Name: "weather"}, {Name: "book"}}, true},
		{trajectory.Subset, []trajectory.Call{{Name: "search"}}, false},
	} {
		if err := trajectory.Match(actual, tc.expected, tc.mode); (err == nil) != tc.ok {
			t.Errorf("%s %v: err=%v, want ok=%v", tc.mode, tc.expected, err, tc.ok)
		}
	}
}

// Of reads an agent run's tool calls in order.
func TestOfAgentRun(t *testing.T) {
	weather := tool.Func(tool.Spec{Name: "weather", Version: "1", Effect: tool.EffectReadOnly, Description: "w"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("sunny", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "a", ToolName: "weather", Input: json.RawMessage(`{"city":"Oslo"}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "sunny"}}}},
	}})
	a, _ := agentkit.New(m, agentkit.WithTools(weather))
	res, err := a.Invoke(context.Background(), "", agentkit.Prompt("weather?"))
	if err != nil {
		t.Fatal(err)
	}
	if err := trajectory.Match(trajectory.Of(res.Messages), []trajectory.Call{call("weather", `{"city":"Oslo"}`)}, trajectory.Strict); err != nil {
		t.Fatal(err)
	}
}
