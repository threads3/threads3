// Package mwtest checks the determinism and mutation rules of agent
// middleware wrappers.
package mwtest

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Case is one fixed middleware input.
type Case struct {
	Name    string
	Request agent.ModelRequest
	Call    agent.ToolCall
}

// DefaultCases covers a first turn, a tool call, and a longer conversation.
func DefaultCases() []Case {
	user := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}
	assistant := schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}
	result := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c1", Content: []schema.Block{{Type: schema.BlockText, Text: "answer"}}}}}
	return []Case{
		{Name: "first-turn", Request: agent.ModelRequest{Messages: []schema.Message{user}}, Call: agent.ToolCall{ID: "c1", Name: "lookup", Input: json.RawMessage(`{}`)}},
		{Name: "after-tool-result", Request: agent.ModelRequest{Messages: []schema.Message{user, assistant, result}}, Call: agent.ToolCall{ID: "c2", Name: "lookup", Input: json.RawMessage(`{"q":"x"}`)}},
		{Name: "long-conversation", Request: agent.ModelRequest{Messages: []schema.Message{user, assistant, result, user, assistant, result}}, Call: agent.ToolCall{ID: "c3", Name: "lookup", Input: json.RawMessage(`{"q":"long"}`)}},
	}
}

// Check reports every problem as a test error.
func Check(t *testing.T, mw agent.Middleware, cases ...Case) {
	t.Helper()
	for _, p := range Problems(mw, cases...) {
		t.Error(p)
	}
}

// Problems runs each wrapper twice per case. Results must be identical and
// wrappers must not edit the request or call input in place.
func Problems(mw agent.Middleware, cases ...Case) []string {
	if len(cases) == 0 {
		cases = DefaultCases()
	}
	var out []string
	for _, tc := range cases {
		name := tc.Name
		if name == "" {
			name = "case"
		}
		if w, ok := mw.(agent.ModelWrapper); ok {
			out = append(out, modelProblems(mw.Name(), name, w, tc.Request)...)
		}
		if w, ok := mw.(agent.ToolWrapper); ok {
			out = append(out, toolProblems(mw.Name(), name, w, tc.Call)...)
		}
	}
	return out
}

func modelProblems(mwName, caseName string, w agent.ModelWrapper, base agent.ModelRequest) []string {
	run := func() (*agent.ModelResponse, string, agent.ModelRequest) {
		req := deepCopy(base)
		next := agent.ModelHandler(func(context.Context, *agent.ModelRequest) (*agent.ModelResponse, error) {
			return &agent.ModelResponse{Message: schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
				Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}, End: true}, nil
		})
		resp, err := w.WrapModel(next)(context.Background(), &req)
		es := ""
		if err != nil {
			es = err.Error()
		}
		return resp, es, req
	}
	r1, e1, after1 := run()
	r2, e2, after2 := run()
	var out []string
	prefix := fmt.Sprintf("%s/%s wrap_model", mwName, caseName)
	if !reflect.DeepEqual(r1, r2) || e1 != e2 {
		out = append(out, prefix+" is not deterministic")
	}
	if !reflect.DeepEqual(after1, base) || !reflect.DeepEqual(after2, base) {
		out = append(out, prefix+" edited the request in place")
	}
	return out
}

func toolProblems(mwName, caseName string, w agent.ToolWrapper, base agent.ToolCall) []string {
	run := func() (tool.Result, string, agent.ToolCall) {
		call := deepCopy(base)
		next := agent.ToolHandler(func(durable.Ctx, *agent.ToolCall) (agent.ToolOutcome, error) {
			return agent.ToolOutcome{Result: tool.TextResult("ok", false)}, nil
		})
		res, err := w.WrapTool(next)(durable.Ctx{}, &call)
		es := ""
		if err != nil {
			es = err.Error()
		}
		return res.Result, es, call
	}
	r1, e1, after1 := run()
	r2, e2, after2 := run()
	var out []string
	prefix := fmt.Sprintf("%s/%s wrap_tool", mwName, caseName)
	if !reflect.DeepEqual(r1, r2) || e1 != e2 {
		out = append(out, prefix+" is not deterministic")
	}
	if !reflect.DeepEqual(after1, base) || !reflect.DeepEqual(after2, base) {
		out = append(out, prefix+" edited the call in place")
	}
	return out
}

func deepCopy[T any](v T) T {
	raw, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return v
	}
	return out
}
