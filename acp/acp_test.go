package acp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/acp"
	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// A client initializes, opens a session and prompts; the agent streams
// updates, asks permission for a tool (the client allows it) and ends the
// turn with end_turn.
func TestACPPromptTurn(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ran := false
	write := tool.Func(tool.Spec{Name: "write_note", Version: "1", Effect: tool.EffectExternalWrite, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			ran = true
			return tool.TextResult("noted", false), nil
		})
	reg := tool.NewRegistry()
	_ = reg.Register(write)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "write_note", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "all done"}}}},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm}, Tools: reg, Workdir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	srv := &acp.Server{Engine: e, Definition: func(cwd string) (agent.Definition, error) {
		return agent.Definition{Name: "t", Instructions: "x", Tools: []string{"write_note"}, Model: "fake",
			Policy: policy.Config{Mode: policy.ModeSuggest}}, nil
	}}
	cin, sin := io.Pipe()
	sout, cout := io.Pipe()
	go func() { _ = srv.Serve(context.Background(), cin, cout); cout.Close() }()
	enc := json.NewEncoder(sin)
	rd := bufio.NewScanner(sout)
	rd.Buffer(make([]byte, 1<<20), 1<<20)
	type msg struct {
		ID     *int64          `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
		Result json.RawMessage `json:"result"`
		Error  json.RawMessage `json:"error"`
	}
	next := func() msg {
		done := make(chan msg, 1)
		go func() {
			var m msg
			if rd.Scan() {
				_ = json.Unmarshal(rd.Bytes(), &m)
			}
			done <- m
		}()
		select {
		case m := <-done:
			return m
		case <-time.After(10 * time.Second):
			t.Fatal("no message from the agent")
		}
		return msg{}
	}
	call := func(id int, method string, params any) {
		_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	}
	call(0, "initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}})
	if m := next(); !strings.Contains(string(m.Result), `"protocolVersion":1`) {
		t.Fatalf("initialize: %s %s", m.Result, m.Error)
	}
	call(1, "session/new", map[string]any{"cwd": "/tmp", "mcpServers": []any{}})
	m := next()
	var nw struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(m.Result, &nw)
	if nw.SessionID == "" {
		t.Fatalf("session/new: %s %s", m.Result, m.Error)
	}
	call(2, "session/prompt", map[string]any{"sessionId": nw.SessionID, "prompt": []any{map[string]any{"type": "text", "text": "note it"}}})
	var updates []string
	for {
		m := next()
		switch {
		case m.Method == "session/update":
			var p struct {
				Update map[string]any `json:"update"`
			}
			_ = json.Unmarshal(m.Params, &p)
			updates = append(updates, p.Update["sessionUpdate"].(string))
		case m.Method == "session/request_permission":
			_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": *m.ID, "result": map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow-once"}}})
		case m.ID != nil && *m.ID == 2:
			if !strings.Contains(string(m.Result), `"stopReason":"end_turn"`) {
				t.Fatalf("prompt result: %s %s", m.Result, m.Error)
			}
			got := strings.Join(updates, ",")
			if !ran || !strings.Contains(got, "tool_call") || !strings.Contains(got, "tool_call_update") {
				t.Fatalf("ran %v, updates %s", ran, got)
			}
			call(3, "nope", nil)
			if m := next(); !strings.Contains(string(m.Error), "-32601") {
				t.Fatalf("unknown method: %s", m.Error)
			}
			return
		}
	}
}

// A sub-agent's approval reaches the client as session/request_permission
// like the agent's own; its tool call carries the child's input and result.
func TestACPSubagentApproval(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	reg := tool.NewRegistry()
	_ = reg.Register(tool.Func(tool.Spec{Name: "write_note", Version: "1", Effect: tool.EffectExternalWrite, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("noted by child", false), nil
		}))
	use := func(id, name, input string) fake.Step {
		return fake.Step{Message: &schema.Message{ID: "m" + id, Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
	}
	say := func(text string) fake.Step {
		return fake.Step{Message: &schema.Message{ID: "t" + text, Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{
		use("t1", "task", `{"description":"write it","subagent_type":"general-purpose"}`),
		use("c1", "write_note", `{"text":"hello"}`),
		say("child done"),
		say("all done"),
	}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm}, Tools: reg, Workdir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	srv := &acp.Server{Engine: e, Definition: func(cwd string) (agent.Definition, error) {
		return agent.Definition{Name: "t", Instructions: "x", Tools: []string{"task", "write_note"}, Model: "fake",
			Policy: policy.Config{Mode: policy.ModeSuggest, Rules: []policy.Rule{{Tool: "task", Decision: policy.DecisionAllow}}}}, nil
	}}
	cin, sin := io.Pipe()
	sout, cout := io.Pipe()
	go func() { _ = srv.Serve(context.Background(), cin, cout); cout.Close() }()
	enc := json.NewEncoder(sin)
	rd := bufio.NewScanner(sout)
	rd.Buffer(make([]byte, 1<<20), 1<<20)
	type msg struct {
		ID     *int64          `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
		Result json.RawMessage `json:"result"`
	}
	lines := make(chan msg, 64)
	go func() {
		for rd.Scan() {
			var m msg
			_ = json.Unmarshal(rd.Bytes(), &m)
			lines <- m
		}
		close(lines)
	}()
	next := func() msg {
		select {
		case m := <-lines:
			return m
		case <-time.After(10 * time.Second):
			t.Fatal("no message from the agent (a dropped sub-agent approval hangs the turn)")
		}
		return msg{}
	}
	call := func(id int, method string, params any) {
		_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	}
	call(0, "initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}})
	next()
	call(1, "session/new", map[string]any{"cwd": "/tmp", "mcpServers": []any{}})
	var nw struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(next().Result, &nw)
	call(2, "session/prompt", map[string]any{"sessionId": nw.SessionID, "prompt": []any{map[string]any{"type": "text", "text": "note it"}}})
	asked, input, result := false, false, false
	for {
		m := next()
		switch {
		case m.Method == "session/request_permission":
			if !strings.Contains(string(m.Params), `"toolCallId":"c1"`) {
				t.Fatalf("permission: %s", m.Params)
			}
			asked = true
			_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": *m.ID, "result": map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow-once"}}})
		case m.Method == "session/update" && strings.Contains(string(m.Params), `"toolCallId":"c1"`):
			input = input || strings.Contains(string(m.Params), `"rawInput":{"text":"hello"}`)
			result = result || strings.Contains(string(m.Params), "noted by child")
		case m.ID != nil && *m.ID == 2:
			if !strings.Contains(string(m.Result), `"stopReason":"end_turn"`) || !asked || !input || !result {
				t.Fatalf("result %s asked=%v input=%v result=%v", m.Result, asked, input, result)
			}
			return
		}
	}
}

// ask_user reaches the client as a permission request titled with the
// question whose options are the suggested answers; picking one answers.
func TestACPAskUser(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "q1", ToolName: "ask_user", Input: json.RawMessage(`{"question":"Which plan?","options":["A","B"]}`)}}}},
		{Message: &schema.Message{ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm}, Tools: tool.NewRegistry(), Workdir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	srv := &acp.Server{Engine: e, Definition: func(cwd string) (agent.Definition, error) {
		return agent.Definition{Name: "t", Instructions: "x", Tools: []string{"ask_user"}, Model: "fake",
			Policy: policy.Config{Mode: policy.ModeFullAuto}}, nil
	}}
	cin, sin := io.Pipe()
	sout, cout := io.Pipe()
	go func() { _ = srv.Serve(context.Background(), cin, cout); cout.Close() }()
	enc := json.NewEncoder(sin)
	rd := bufio.NewScanner(sout)
	rd.Buffer(make([]byte, 1<<20), 1<<20)
	type msg struct {
		ID     *int64          `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
		Result json.RawMessage `json:"result"`
	}
	lines := make(chan msg, 64)
	go func() {
		for rd.Scan() {
			var m msg
			_ = json.Unmarshal(rd.Bytes(), &m)
			lines <- m
		}
		close(lines)
	}()
	call := func(id int, method string, params any) {
		_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	}
	call(0, "initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}})
	call(1, "session/new", map[string]any{"cwd": "/tmp", "mcpServers": []any{}})
	var sid string
	asked := false
	timeout := time.After(10 * time.Second)
	for {
		var m msg
		select {
		case m = <-lines:
		case <-timeout:
			t.Fatal("timed out")
		}
		switch {
		case m.ID != nil && *m.ID == 1 && m.Method == "":
			var nw struct {
				SessionID string `json:"sessionId"`
			}
			_ = json.Unmarshal(m.Result, &nw)
			sid = nw.SessionID
			call(2, "session/prompt", map[string]any{"sessionId": sid, "prompt": []any{map[string]any{"type": "text", "text": "upgrade"}}})
		case m.Method == "session/request_permission":
			var p struct {
				ToolCall struct{ Title string } `json:"toolCall"`
				Options  []struct{ OptionID, Name string }
			}
			_ = json.Unmarshal(m.Params, &p)
			if p.ToolCall.Title != "Which plan?" || len(p.Options) != 3 || p.Options[1].Name != "B" {
				t.Fatalf("question: %s", m.Params)
			}
			asked = true
			_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": *m.ID, "result": map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": p.Options[1].OptionID}}})
		case m.ID != nil && *m.ID == 2 && m.Method == "":
			if !asked || !strings.Contains(string(m.Result), "end_turn") {
				t.Fatalf("prompt: %s asked=%v", m.Result, asked)
			}
			v, err := e.Get(context.Background(), firstRun(t, e))
			if err != nil || len(v.Calls) != 1 || v.Calls[0].Result == nil || v.Calls[0].Result.Content[0].Text != "The user answered: B" {
				t.Fatalf("call: %+v %v", v.Calls, err)
			}
			return
		}
	}
}

func firstRun(t *testing.T, e *runtime.Engine) string {
	t.Helper()
	runs, err := e.ListRuns(context.Background(), 1)
	if err != nil || len(runs) == 0 {
		t.Fatalf("runs: %v %v", runs, err)
	}
	return runs[0].ID
}
