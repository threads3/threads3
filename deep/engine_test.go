package deep_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/a2a"
	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/server"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// deepEngine is an engine serving deep agent definitions.
func deepEngine(t *testing.T, steps ...fake.Step) (*runtime.Engine, *fake.Model) {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: steps})
	var e *runtime.Engine
	host := &deep.EngineHost{Models: func(n string) (model.Model, error) { return e.ResolveModel(n) }, Saver: storesaver.New(st, "deep-subagents")}
	e, err = runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1},
		DefinitionAgentMiddleware: host.Middleware, SubThreadScopes: []string{"deep-subagents"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e, fm
}

// A deep agent is served over A2A like any engine agent.
func TestDeepAgentOverA2A(t *testing.T) {
	e, _ := deepEngine(t,
		engineCall("c1", "write_file", `{"file_path":"/notes.md","content":"remember"}`),
		fake.Step{Message: &schema.Message{ID: "m-end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "noted"}}}})
	def := agent.Definition{Name: "deep", Model: "fake", Instructions: "x", Policy: policy.Config{Mode: policy.ModeFullAuto},
		Extensions: map[string]json.RawMessage{deep.ExtDeep: json.RawMessage(`{}`)}}
	srv := a2a.New(a2a.Config{Engine: e, Agent: def, Name: "deep", Description: "a deep agent", URL: "http://x/a2a/v1"})
	ts := httptest.NewServer(server.New(server.Config{Engine: e, Token: "tok", A2A: srv}))
	t.Cleanup(ts.Close)
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": map[string]any{
		"message": map[string]any{"messageId": "u1", "role": "ROLE_USER", "parts": []any{map[string]any{"text": "take a note"}}}}})
	req, _ := http.NewRequest("POST", ts.URL+"/a2a/v1", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("A2A-Version", "1.0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(raw), "TASK_STATE_COMPLETED") || !strings.Contains(string(raw), "noted") {
		t.Fatalf("A2A response: %s", raw)
	}
}

func engineCall(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{ID: "m-" + id, Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

// A definition marked threads3.deep runs on the engine with the deep
// harness: its tools (todo list, filesystem, task) are offered and run
// under the engine's policy, and the files persist in the thread.
func TestEngineServesDeepAgentDefinitions(t *testing.T) {
	e, fm := deepEngine(t,
		engineCall("c1", "todo_write", `{"todos":[{"content":"write the report","status":"in_progress"}]}`),
		engineCall("c2", "write_file", `{"file_path":"/report.md","content":"# Report"}`),
		engineCall("c3", "read_file", `{"file_path":"/report.md"}`),
		fake.Step{Message: &schema.Message{ID: "m-end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}})
	def := agent.Definition{Name: "researcher", Model: "fake", Instructions: "You research.",
		Policy:     policy.Config{Mode: policy.ModeFullAuto},
		Extensions: map[string]json.RawMessage{deep.ExtDeep: json.RawMessage(`{"subagents":[{"name":"critic","description":"reviews drafts"}]}`)}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("write a report")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Record.Status != store.RunSucceeded || len(v.Calls) != 3 {
		t.Fatalf("run %s %+v calls=%d", v.Record.Status, v.Record.Error, len(v.Calls))
	}
	for _, c := range v.Calls {
		if c.Status != store.CallSucceeded {
			t.Fatalf("call %s: %s %+v", c.Name, c.Status, c.Result)
		}
	}
	if got := v.Calls[2].Result.Content[0].Text; !strings.Contains(got, "# Report") {
		t.Fatalf("read_file: %q", got)
	}
	req := fm.Requests()[0]
	var names []string
	for _, d := range req.Tools {
		names = append(names, d.Name)
	}
	for _, want := range []string{"todo_write", "write_file", "ls", "task"} {
		if !strings.Contains(","+strings.Join(names, ",")+",", ","+want+",") {
			t.Fatalf("tool %s not offered: %v", want, names)
		}
	}
	if !strings.Contains(req.System, "critic") {
		t.Fatalf("sub-agents not described in the prompt: %.300s", req.System)
	}
}

// A deep agent delegates a background task to a remote agent served over
// A2A; the result is reported on its next turn.
func TestRemoteAsyncSubAgentOverA2A(t *testing.T) {
	remote, _ := deepEngine(t, fake.Step{Message: &schema.Message{ID: "r-end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: "remote report"}}}})
	srv := a2a.New(a2a.Config{Engine: remote, Agent: agent.Definition{Name: "analyst", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}},
		Name: "analyst", Description: "remote analyst", URL: "http://x/a2a/v1"})
	ts := httptest.NewServer(server.New(server.Config{Engine: remote, Token: "tok", A2A: srv}))
	t.Cleanup(ts.Close)

	steps := []fake.Step{engineCall("s1", "start_async_task", `{"description":"analyse the market","subagent_type":"analyst"}`)}
	for i := 0; i < 120; i++ {
		steps = append(steps, fake.Step{Message: &schema.Message{ID: fmt.Sprint("a", i), Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}})
	}
	m := fake.New(fake.Config{Steps: steps})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithRemoteSubAgents(deep.RemoteSubAgent{
		Name: "analyst", Description: "remote analyst", Agent: a2a.RemoteTasks{C: &a2a.Client{URL: ts.URL + "/a2a/v1", Token: "tok"}}}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := a.Invoke(ctx, "boss", agentkit.Prompt("start it")); err != nil {
		t.Fatal(err)
	}
	// the remote task finishes; the next turn carries the notification
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := a.Invoke(ctx, "boss", agentkit.Prompt("any news?")); err != nil {
			t.Fatal(err)
		}
		reqs := m.Requests()
		last := reqs[len(reqs)-1]
		if strings.Contains(fmt.Sprint(last.Messages), "remote report") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no notification: %v", last.Messages)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// On the engine, a finished remote task wakes the idle supervisor: a new
// run on its task carries the notification without a user message.
func TestRemoteTaskWakesTheSupervisorOnTheEngine(t *testing.T) {
	remote, _ := deepEngine(t, fake.Step{Message: &schema.Message{ID: "r-end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: "remote report"}}}})
	srv := a2a.New(a2a.Config{Engine: remote, Agent: agent.Definition{Name: "analyst", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}},
		Name: "analyst", Description: "remote analyst", URL: "http://x/a2a/v1"})
	ts := httptest.NewServer(server.New(server.Config{Engine: remote, Token: "tok", A2A: srv}))
	t.Cleanup(ts.Close)

	st, err := sqlite.Open(filepath.Join(t.TempDir(), "p.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		engineCall("s1", "start_async_task", `{"description":"analyse the market","subagent_type":"analyst"}`),
		{Message: &schema.Message{ID: "p1", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "started"}}}},
		{Message: &schema.Message{ID: "p2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "the report is in"}}}},
	}})
	var e *runtime.Engine
	host := &deep.EngineHost{Models: func(n string) (model.Model, error) { return e.ResolveModel(n) }, Saver: storesaver.New(st, "deep-subagents"),
		Remote: map[string]deep.RemoteSubAgent{"analyst": {Name: "analyst", Description: "remote analyst",
			Agent: a2a.RemoteTasks{C: &a2a.Client{URL: ts.URL + "/a2a/v1", Token: "tok"}}}},
		Wake: func(ctx context.Context, def agent.Definition, taskID string) {
			_, _ = e.Submit(ctx, runtime.SubmitRequest{TaskID: taskID, Definition: def, Multitask: runtime.MultitaskEnqueue, Input: runtime.TextInput("[update]")})
		}}
	e, err = runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1}, DefinitionAgentMiddleware: host.Middleware})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	def := agent.Definition{Name: "boss", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto},
		Extensions: map[string]json.RawMessage{deep.ExtDeep: json.RawMessage(`{"no_general_purpose":true,"remote":["analyst"]}`)}}
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("start it")})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		runs, _ := e.RunsOfTask(context.Background(), ref.TaskID)
		if len(runs) >= 2 {
			last := runs[len(runs)-1]
			if last.Status == store.RunSucceeded {
				reqs := fm.Requests()
				if !strings.Contains(fmt.Sprint(reqs[len(reqs)-1].Messages), "remote report") {
					t.Fatalf("woken run lacks the notification: %v", reqs[len(reqs)-1].Messages)
				}
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("supervisor not woken: %d runs", len(runs))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// EngineHost: a broken spec fails visibly, the main stack leaves
// compaction to the engine, and a re-registered model rebuilds the harness.
func TestEngineHostHarnessLifecycle(t *testing.T) {
	models := map[string]model.Model{"a": fake.New(fake.Config{})}
	host := &deep.EngineHost{Models: func(n string) (model.Model, error) {
		if m, ok := models[n]; ok {
			return m, nil
		}
		return nil, fmt.Errorf("no model %q", n)
	}}
	t.Cleanup(func() { host.Close() })
	def := agent.Definition{Name: "d", Model: "a", Extensions: map[string]json.RawMessage{deep.ExtDeep: json.RawMessage(`{}`)}}
	names := func(ms []agentkit.Middleware) []string {
		var out []string
		for _, m := range ms {
			out = append(out, m.Name())
		}
		return out
	}
	first := host.Middleware(def)
	if got := strings.Join(names(first), ","); strings.Contains(got, "summarization") || !strings.Contains(got, "filesystem") {
		t.Fatalf("stack: %s", got)
	}
	fsOf := func(ms []agentkit.Middleware) agentkit.Middleware {
		for _, m := range ms {
			if m.Name() == "filesystem" {
				return m
			}
		}
		return nil
	}
	if fsOf(host.Middleware(def)) != fsOf(first) {
		t.Fatal("harness rebuilt without a change")
	}
	models["a"] = fake.New(fake.Config{})
	if fsOf(host.Middleware(def)) == fsOf(first) {
		t.Fatal("re-registered model kept the old harness")
	}
	bad := def
	bad.Extensions = map[string]json.RawMessage{deep.ExtDeep: json.RawMessage(`{"nope":1}`)}
	mws := host.Middleware(bad)
	w, ok := mws[0].(agentkit.WrapModelCallHook)
	if len(mws) != 1 || !ok {
		t.Fatalf("broken spec: %v", names(mws))
	}
	if _, err := w.WrapModelCall(context.Background(), &agentkit.ModelRequest{}, nil); err == nil || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("broken spec error: %v", err)
	}
}

// A finished run takes its deep sub-agent threads with it.
func TestEngineDeletesDeepSubagentThreads(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		engineCall("c1", "task", `{"description":"review the plan","subagent_type":"critic"}`),
		{Message: &schema.Message{ID: "m-sub", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "looks fine"}}}},
		{Message: &schema.Message{ID: "m-end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	var e *runtime.Engine
	saver := storesaver.New(st, "deep-subagents")
	host := &deep.EngineHost{Models: func(n string) (model.Model, error) { return e.ResolveModel(n) }, Saver: saver}
	e, err = runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1},
		DefinitionAgentMiddleware: host.Middleware, SubThreadScopes: []string{"deep-subagents"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	def := agent.Definition{Name: "lead", Model: "fake", Instructions: "x", Policy: policy.Config{Mode: policy.ModeFullAuto},
		Extensions: map[string]json.RawMessage{deep.ExtDeep: json.RawMessage(`{"subagents":[{"name":"critic","description":"reviews"}],"no_general_purpose":true}`)}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("plan")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil || v.Record.Status != store.RunSucceeded || !strings.Contains(v.Calls[0].Result.Content[0].Text, "looks fine") {
		t.Fatalf("run: %v %s %+v", err, v.Record.Status, v.Calls[0].Result)
	}
	if _, err := saver.Get(ctx, v.Record.Scope+"/"+ref.RunID+"/task/c1", ""); err == nil {
		t.Fatal("sub-agent thread kept after the run finished")
	}
}

// With EngineHost.Children a deep sub-agent runs as an engine child run.
func TestDeepSubagentAsEngineChildRun(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		engineCall("c1", "task", `{"description":"review the plan","subagent_type":"critic"}`),
		{Message: &schema.Message{ID: "m-sub", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "looks fine"}}}},
		{Message: &schema.Message{ID: "m-end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	var e *runtime.Engine
	host := &deep.EngineHost{Models: func(n string) (model.Model, error) { return e.ResolveModel(n) }, Saver: storesaver.New(st, "deep-subagents"),
		Children: func(ctx context.Context, c tool.Call, child agent.Definition, prompt, desc, key string) tool.Result {
			return e.RunChildTask(ctx, c, child, prompt, desc, key)
		}}
	e, err = runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1}, DefinitionAgentMiddleware: host.Middleware})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	def := agent.Definition{Name: "lead", Model: "fake", Instructions: "x", Policy: policy.Config{Mode: policy.ModeFullAuto},
		Extensions: map[string]json.RawMessage{deep.ExtDeep: json.RawMessage(`{"subagents":[{"name":"critic","description":"reviews","system_prompt":"You review."}],"no_general_purpose":true}`)}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("plan")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil || v.Record.Status != store.RunSucceeded || !strings.Contains(v.Calls[0].Result.Content[0].Text, "looks fine") {
		t.Fatalf("run: %v %s %+v", err, v.Record.Status, v.Calls[0].Result)
	}
	var kids []store.RunRecord
	_ = st.Read(ctx, func(tx store.Tx) (err error) {
		kids, err = tx.Runs().ListChildren(ctx, v.Record.Scope, ref.RunID)
		return err
	})
	if len(kids) != 1 || kids[0].Definition.Name != "critic" || kids[0].Definition.Instructions != "You review." || kids[0].Status != store.RunSucceeded {
		t.Fatalf("child runs: %+v", kids)
	}
}

type testRuns struct{ e **runtime.Engine }

func (r testRuns) Start(ctx context.Context, c tool.Call, child agent.Definition, prompt, desc, key string) (string, error) {
	return (*r.e).StartChildTask(ctx, c, child, prompt, desc, key)
}
func (r testRuns) Status(ctx context.Context, scope, id string) (string, string, error) {
	return (*r.e).ChildTaskStatus(ctx, scope, id)
}
func (r testRuns) Update(ctx context.Context, scope, id, text string) (string, error) {
	return (*r.e).UpdateChildTask(ctx, scope, id, text)
}
func (r testRuns) Cancel(ctx context.Context, scope, id string) error {
	return (*r.e).Cancel(runtime.WithScope(ctx, scope), id)
}

// A background deep sub-agent runs as an engine child run; the next turn
// of the supervisor checks it through the engine.
func TestDeepBackgroundTaskAsEngineChildRun(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	end := func(id, txt string) fake.Step {
		return fake.Step{Message: &schema.Message{ID: id, Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: txt}}}}
	}
	main := fake.New(fake.Config{Steps: []fake.Step{
		engineCall("c1", "start_async_task", `{"description":"research the topic","subagent_type":"scout"}`), end("m1", "started"),
	}})
	kid := fake.New(fake.Config{Steps: []fake.Step{end("k1", "scout report")}})
	var e *runtime.Engine
	host := &deep.EngineHost{Models: func(n string) (model.Model, error) { return e.ResolveModel(n) }, Saver: storesaver.New(st, "deep-subagents"),
		Background: testRuns{&e}}
	e, err = runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": main, "kid": kid},
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Retry: model.RetryConfig{MaxAttempts: 1}, DefinitionAgentMiddleware: host.Middleware})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	def := agent.Definition{Name: "lead", Model: "fake", Instructions: "x", Policy: policy.Config{Mode: policy.ModeFullAuto},
		Extensions: map[string]json.RawMessage{deep.ExtDeep: json.RawMessage(`{"subagents":[{"name":"scout","description":"researches","model":"kid","background":true}],"no_general_purpose":true}`)}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil || len(v.Calls) != 1 || !strings.Contains(v.Calls[0].Result.Content[0].Text, "started task") {
		t.Fatalf("run: %v %s %+v", err, v.Record.Status, v.Calls)
	}
	for {
		var kids []store.RunRecord
		_ = st.Read(ctx, func(tx store.Tx) (err error) {
			kids, err = tx.Runs().ListChildren(ctx, v.Record.Scope, ref.RunID)
			return err
		})
		if len(kids) == 1 && kids[0].Status == store.RunSucceeded {
			if kids[0].Result != "scout report" || kids[0].Definition.Name != "scout" {
				t.Fatalf("child: %+v", kids[0])
			}
			status, res, err := e.ChildTaskStatus(ctx, v.Record.Scope, kids[0].ID)
			if err != nil || status != store.RunSucceeded || res != "scout report" {
				t.Fatalf("status: %s %q %v", status, res, err)
			}
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("child runs: %+v", kids)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The engine's coding tools are deep's implementation (coding names, the
// engine workspace, hidden state dir) next to bash and todo_write.
func TestEngineCodingToolsAreDeeps(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	work := t.TempDir()
	fm := fake.New(fake.Config{Steps: []fake.Step{
		engineCall("c1", "write_file", `{"path":"src/a.go","content":"package a"}`),
		engineCall("c2", "read_file", `{"path":"src/a.go"}`),
		engineCall("c3", "list_dir", `{"path":"src"}`),
		engineCall("c4", "read_file", `{"path":".threads3/secret"}`),
		{Message: &schema.Message{ID: "m-end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	_ = os.MkdirAll(filepath.Join(work, ".threads3"), 0o755)
	_ = os.WriteFile(filepath.Join(work, ".threads3", "secret"), []byte("token"), 0o600)
	reg := tool.NewRegistry()
	for _, tl := range deep.CodingTools() {
		reg.Register(tl)
	}
	var e *runtime.Engine
	host := &deep.EngineHost{Models: func(n string) (model.Model, error) { return e.ResolveModel(n) }, Saver: storesaver.New(st, "deep-subagents")}
	e, err = runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: reg, Workdir: work, StateDir: filepath.Join(work, ".threads3"), Retry: model.RetryConfig{MaxAttempts: 1}, DefinitionAgentMiddleware: host.Middleware})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	def := agent.Definition{Name: "coder", Model: "fake", Instructions: "x", Policy: policy.Config{Mode: policy.ModeFullAuto},
		Tools: []string{"read_file", "write_file", "edit_file", "list_dir", "glob", "grep", "bash", "todo_write"}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil || v.Record.Status != store.RunSucceeded || len(v.Calls) != 4 {
		t.Fatalf("run: %v %s %+v", err, v.Record.Status, v.Record.Error)
	}
	if b, err := os.ReadFile(filepath.Join(work, "src", "a.go")); err != nil || string(b) != "package a" {
		t.Fatalf("file: %q %v", b, err)
	}
	if got := v.Calls[1].Result.Content[0].Text; !strings.Contains(got, "package a") {
		t.Fatalf("read_file: %q", got)
	}
	if got := v.Calls[2].Result.Content[0].Text; got != "a.go\t9" { // the engine's list_dir format
		t.Fatalf("list_dir: %q", got)
	}
	if !v.Calls[3].Result.IsError {
		t.Fatalf("state dir readable: %+v", v.Calls[3].Result)
	}
	var names []string
	for _, d := range fm.Requests()[0].Tools {
		names = append(names, d.Name)
		if d.Name == "read_file" && !strings.Contains(string(d.InputSchema), `"path"`) {
			t.Fatalf("read_file schema: %s", d.InputSchema)
		}
	}
	for _, want := range []string{"bash", "todo_write", "list_dir"} {
		if !slices.Contains(names, want) {
			t.Fatalf("%s not offered: %v", want, names)
		}
	}
	if slices.Contains(names, "ls") || slices.Contains(names, "task") || slices.Contains(names, "write_todos") {
		t.Fatalf("deep extras offered: %v", names)
	}
}
