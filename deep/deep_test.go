package deep_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	sqlitestore "github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

var ctx = context.Background()

func text(s string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func call(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func toolText(r *agentkit.Result, callID string) string {
	for _, m := range r.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && b.ToolCallID == callID {
				return agentkit.TextOf(schema.Message{Content: b.Content})
			}
		}
	}
	return ""
}

func TestStateFilesAndTodos(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t", "todo_write", `{"todos":[{"content":"write notes","status":"in_progress"}]}`),
		call("w", "write_file", `{"file_path":"notes/a.md","content":"hello\nworld\n"}`),
		call("r", "read_file", `{"file_path":"/notes/a.md"}`),
		text("saved"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t1", agentkit.Prompt("take notes"))
	if err != nil || res.Text() != "saved" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	if files := deep.Files.Get(res.State); files["/notes/a.md"] == nil || files["/notes/a.md"].Content != "hello\nworld\n" {
		t.Fatalf("files = %v", files)
	}
	if !strings.Contains(toolText(res, "r"), "world") {
		t.Fatalf("read = %q", toolText(res, "r"))
	}
	if todos := deep.Todos.Get(res.State); len(todos) != 1 || todos[0].Status != "in_progress" {
		t.Fatalf("todos = %v", todos)
	}
	sys := m.Requests()[3].System
	for _, want := range []string{"## Planning", "## Files"} {
		if !strings.Contains(sys, want) {
			t.Errorf("system prompt lacks %q", want)
		}
	}
	// Files are private to the thread.
	m2 := fake.New(fake.Config{Steps: []fake.Step{call("r", "read_file", `{"file_path":"/notes/a.md"}`), text("x")}})
	b, _ := deep.New(m2, deep.InMemory(), deep.WithoutGeneralPurpose())
	res, _ = b.Invoke(ctx, "other", agentkit.Prompt("read"))
	if !strings.Contains(toolText(res, "r"), "not") && !strings.Contains(toolText(res, "r"), "exist") {
		t.Fatalf("other thread read: %q", toolText(res, "r"))
	}
}

func TestSubAgentWithNestedApproval(t *testing.T) {
	var sent atomic.Int32
	send := tool.Func(tool.Spec{Name: "send_email", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			sent.Add(1)
			return tool.TextResult("sent", false), nil
		})
	// One scripted model serves the parent and the child in call order.
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("p1", "task", `{"description":"email the team","subagent_type":"general-purpose"}`),
		call("c1", "send_email", `{"to":"team"}`),
		text("child: email sent"),
		text("parent: all done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithTools(send), deep.WithInterruptOn("send_email"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("tell the team"))
	if err != nil || !res.Interrupted() {
		t.Fatalf("%+v %v", res, err)
	}
	reqs := agentkit.Requests(res)
	if len(reqs) != 1 {
		t.Fatalf("requests = %v", reqs)
	}
	for _, r := range reqs {
		if r.Agent != deep.GeneralPurpose || len(r.Nested) != 1 {
			t.Fatalf("request = %+v", r)
		}
	}
	res, err = a.Invoke(ctx, "t", agentkit.ApproveAll(res))
	if err != nil || res.Text() != "parent: all done" || sent.Load() != 1 {
		t.Fatalf("%q %v sent=%d", res.Text(), err, sent.Load())
	}
	if got := toolText(res, "p1"); got != "child: email sent" {
		t.Fatalf("task result = %q", got)
	}
}

func TestParallelSubAgentsStreamIntoParent(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "t1", ToolName: "task", Input: json.RawMessage(`{"description":"a","subagent_type":"general-purpose"}`)},
			{Type: schema.BlockToolUse, ToolCallID: "t2", ToolName: "task", Input: json.RawMessage(`{"description":"b","subagent_type":"general-purpose"}`)},
		}}},
		text("child report"), text("child report"),
		text("merged"),
	}})
	a, err := deep.New(m, deep.InMemory())
	if err != nil {
		t.Fatal(err)
	}
	var childText, parentText strings.Builder
	childMsgs := 0
	for ev, err := range a.Stream(ctx, "t", agentkit.Prompt("split it")) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case len(ev.Path) == 1 && ev.Path[0] == deep.GeneralPurpose && ev.Kind == agentkit.EventText:
			childText.WriteString(ev.Text)
		case len(ev.Path) == 1 && ev.Kind == agentkit.EventMessage:
			childMsgs++
		case len(ev.Path) == 0 && ev.Kind == agentkit.EventText:
			parentText.WriteString(ev.Text)
		}
	}
	if childText.String() != "child reportchild report" || parentText.String() != "merged" || childMsgs != 2 {
		t.Fatalf("child=%q parent=%q childMsgs=%d", childText.String(), parentText.String(), childMsgs)
	}
}

func TestFilesystemBackendStaysInRoot(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("s3cret"), 0o644)
	os.Symlink(outside, filepath.Join(root, "link"))
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"file_path":"/out/report.md","content":"done"}`),
		call("x", "read_file", `{"file_path":"/link/secret.txt"}`),
		call("y", "read_file", `{"file_path":"/../secret.txt"}`),
		text("ok"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(root)))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(root, "out", "report.md")); string(b) != "done" {
		t.Fatalf("written = %q", b)
	}
	for _, id := range []string{"x", "y"} {
		if strings.Contains(toolText(res, id), "s3cret") {
			t.Fatalf("%s escaped the root: %q", id, toolText(res, id))
		}
	}
}

func TestDefaultSQLiteSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{text("first"), text("second")}})
	a, err := deep.New(m, deep.WithStateDir(dir), deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("one")); err != nil {
		t.Fatal(err)
	}
	a.Close()
	if _, err := os.Stat(filepath.Join(dir, "deep.db")); err != nil {
		t.Fatal(err)
	}
	b, err := deep.New(m, deep.WithStateDir(dir), deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	res, err := b.Invoke(ctx, "t", agentkit.Prompt("two"))
	if err != nil || len(res.Messages) != 4 || res.Text() != "second" {
		t.Fatalf("%d messages, %q, %v", len(res.Messages), res.Text(), err)
	}
}

func TestSummarizationFoldsRequests(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("a1"), text("SUMMARY"), text("a2")}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithSummarization(deep.SummarizationConfig{Trigger: 1, KeepMessages: 1}))
	if err != nil {
		t.Fatal(err)
	}
	// Turn 2 folds [q1, a1] into a summary in the request; the thread keeps all.
	a.Invoke(ctx, "t", agentkit.Prompt("q1"))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("q2"))
	if err != nil || res.Text() != "a2" || len(res.Messages) != 4 {
		t.Fatalf("%q %v %d messages", res.Text(), err, len(res.Messages))
	}
	req := m.Requests()[2]
	if len(req.Messages) != 2 || !strings.Contains(agentkit.TextOf(req.Messages[0]), "SUMMARY") {
		t.Fatalf("request not folded: %d messages", len(req.Messages))
	}
}

func TestReplaceBuiltinByName(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("x")}})
	replacement := agentkit.DynamicPrompt(deep.NameTodoList, func(kernel.State) string { return "CUSTOM PLAN" })
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithMiddleware(replacement))
	if err != nil {
		t.Fatal(err)
	}
	a.Invoke(ctx, "", agentkit.Prompt("x"))
	req := m.Requests()[0]
	if strings.Contains(req.System, "## Planning") || !strings.Contains(req.System, "CUSTOM PLAN") {
		t.Fatalf("system = %q", req.System)
	}
	for _, td := range req.Tools {
		if td.Name == "todo_write" {
			t.Fatal("replaced middleware's tool still offered")
		}
	}
}

func TestWithStoreKeepsThreadsInTheFrameworkStore(t *testing.T) {
	st, err := sqlitestore.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := fake.New(fake.Config{Steps: []fake.Step{text("one"), text("two")}})
	for i, want := range []int{2, 4} {
		a, err := deep.New(m, deep.WithStore(st, "tenant"), deep.WithoutGeneralPurpose())
		if err != nil {
			t.Fatal(err)
		}
		res, err := a.Invoke(ctx, "t", agentkit.Prompt("q"))
		if err != nil || len(res.Messages) != want {
			t.Fatalf("round %d: %d messages %v", i, len(res.Messages), err)
		}
		a.Close()
	}
}

// Agents sharing a store run a thread one at a time; with reject a second
// Invoke on a running thread fails instead of waiting.
func TestMultitaskRejectAcrossAgentsSharingAStore(t *testing.T) {
	st, err := sqlitestore.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	started, release := make(chan struct{}), make(chan struct{})
	wait := tool.Func(tool.Spec{Name: "wait", Version: "1", Effect: tool.EffectReadOnly, Description: "waits"},
		func(context.Context, tool.Call) (tool.Result, error) {
			close(started)
			<-release
			return tool.TextResult("waited", false), nil
		})
	a, err := deep.New(fake.New(fake.Config{Steps: []fake.Step{call("c1", "wait", `{}`), text("done")}}),
		deep.WithStore(st, "tenant"), deep.WithoutGeneralPurpose(), deep.WithTools(wait))
	if err != nil {
		t.Fatal(err)
	}
	b, err := deep.New(fake.New(fake.Config{Steps: []fake.Step{text("other")}}),
		deep.WithStore(st, "tenant"), deep.WithoutGeneralPurpose(), deep.WithMultitask(kernel.MultitaskReject))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := a.Invoke(ctx, "t", agentkit.Prompt("go")); done <- err }()
	<-started
	if _, err := b.Invoke(ctx, "t", agentkit.Prompt("again")); !errors.Is(err, kernel.ErrThreadBusy) {
		t.Fatalf("second agent: %v, want ErrThreadBusy", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if res, err := b.Invoke(ctx, "t", agentkit.Prompt("again")); err != nil || res.Text() != "other" {
		t.Fatalf("after the first finished: %v", err)
	}
}

// Parallel sub-agent tasks stream apart: each has its own start, messages
// and end, attributed by task id.
func TestStreamByTask(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "t1", ToolName: "task", Input: json.RawMessage(`{"description":"A","subagent_type":"general-purpose"}`)},
			{Type: schema.BlockToolUse, ToolCallID: "t2", ToolName: "task", Input: json.RawMessage(`{"description":"B","subagent_type":"general-purpose"}`)}}}},
		text("report"), text("report"), text("merged"),
	}})
	a, _ := deep.New(m, deep.InMemory())
	starts, ends, msgs := map[string]string{}, map[string]string{}, map[string]int{}
	for te, err := range deep.ByTask(a.Stream(ctx, "t", agentkit.Prompt("go"))) {
		if err != nil {
			t.Fatal(err)
		}
		switch te.Event.Kind {
		case agentkit.EventSubagentStart:
			starts[te.Task] = te.Event.Text
		case agentkit.EventSubagentEnd:
			ends[te.Task] = te.Event.Text
		case agentkit.EventMessage:
			msgs[te.Task]++
		}
	}
	if starts["t1"] != "A" || starts["t2"] != "B" || ends["t1"] != "report" || ends["t2"] != "report" || msgs["t1"] == 0 || msgs["t2"] == 0 || msgs[""] == 0 {
		t.Fatalf("starts=%v ends=%v msgs=%v", starts, ends, msgs)
	}
}

// A forked sub-agent sees the conversation; a response schema gets a
// validated JSON answer (sent back once when it does not match).
func TestTaskForkAndResponseSchema(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{text(`not json`), text(`{"score": 7}`)}})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"rate the plan","subagent_type":"critic","fork":true,"response_schema":{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}}}}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{Name: "critic", Description: "rates", Model: child}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("SECRET-PLAN-42: ship on Monday"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "t1"); got != `{"score":7}` {
		t.Fatalf("structured answer %q", got)
	}
	first := child.Requests()[0].Messages[0].Content[0].Text
	if !strings.Contains(first, "SECRET-PLAN-42") || !strings.Contains(first, "<forked_context>") {
		t.Fatalf("fork context missing: %q", first)
	}
}

// Ready-made agents and functions (graphs, workflows) serve as sub-agents.
func TestCompiledAndFuncSubAgents(t *testing.T) {
	inner := fake.New(fake.Config{Steps: []fake.Step{text("from the ready-made agent")}})
	ready, err := agentkit.New(inner, agentkit.WithName("reviewer"))
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"review","subagent_type":"reviewer"}`),
		call("t2", "task", `{"description":"compute","subagent_type":"pipeline"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithSubAgents(
		deep.SubAgent{Name: "reviewer", Description: "reviews", Agent: ready},
		deep.SubAgent{Name: "pipeline", Description: "a workflow", Run: func(_ context.Context, thread, prompt string) (string, error) {
			calls++
			return "pipeline: " + prompt, nil
		}}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if toolText(res, "t1") != "from the ready-made agent" || toolText(res, "t2") != "pipeline: compute" || calls != 1 {
		t.Fatalf("%q %q calls=%d", toolText(res, "t1"), toolText(res, "t2"), calls)
	}
}

// A sub-agent can have its own file permissions.
func TestSubAgentPermissions(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{call("w", "write_file", `{"file_path":"/notes.md","content":"x"}`), text("tried")}})
	m := fake.New(fake.Config{Steps: []fake.Step{call("t1", "task", `{"description":"write notes","subagent_type":"reader"}`), text("done")}})
	b := deep.FilesystemBackend(t.TempDir())
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithBackend(b), deep.WithSubAgents(deep.SubAgent{
		Name: "reader", Description: "reads only", Model: child,
		Permissions: []deep.Permission{deep.Deny([]deep.Operation{deep.OpWrite}, "/**")}}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Read(ctx, "/notes.md"); err == nil {
		t.Fatal("the read-only sub-agent wrote a file")
	}
}

func TestThreadUIState(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("c1", "todo_write", `{"todos":[{"content":"draft","status":"in_progress"}]}`),
		call("c2", "write_file", `{"file_path":"/draft.md","content":"hi"}`),
		call("c3", "write_file", `{"file_path":"/final.md","content":"x"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithInterruptOn("write_file"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || len(res.Interrupts) != 1 {
		t.Fatalf("%v %d", err, len(res.Interrupts))
	}
	u, err := deep.ThreadUIState(ctx, a, "t")
	if err != nil || len(u.Todos) != 1 || len(u.Approvals) != 1 || len(u.Files) != 0 {
		t.Fatalf("%+v %v", u, err)
	}
	for len(res.Interrupts) > 0 {
		if res, err = a.Invoke(ctx, "t", agentkit.ApproveAll(res)); err != nil {
			t.Fatal(err)
		}
	}
	u, _ = deep.ThreadUIState(ctx, a, "t")
	if len(u.Files) == 0 || u.Files[0] != "/draft.md" {
		t.Fatalf("files %v", u.Files)
	}
}

// Sub-agents record into the parent's model log; the parent thread lists
// their calls (tagged with the sub-agent's name) with its own.
func TestModelLogIncludesSubAgents(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "t1", ToolName: "task", Input: json.RawMessage(`{"description":"a","subagent_type":"general-purpose"}`)},
		}}},
		text("child report"),
		text("done"),
	}})
	log := agentkit.NewModelLog(0)
	a, err := deep.New(m, deep.InMemory(), deep.WithModelLog(log))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("delegate")); err != nil {
		t.Fatal(err)
	}
	calls := log.Calls("t")
	if len(calls) != 3 {
		t.Fatalf("calls: %d", len(calls))
	}
	agents := map[string]int{}
	for _, c := range calls {
		agents[c.Agent]++
	}
	if agents[deep.GeneralPurpose] != 1 {
		t.Fatalf("sub-agent calls: %v", agents)
	}
}

// The plan lives in the conversation (the todo_write call), not in the
// system prompt: updating it must leave the prompt — the provider's cache
// prefix — unchanged. Once the call is folded away the prompt carries it.
func TestPlanKeepsSystemPromptStable(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "todo_write", `{"todos":[{"content":"first step","status":"in_progress"}]}`),
		call("t2", "todo_write", `{"todos":[{"content":"first step","status":"completed"},{"content":"second step","status":"in_progress"}]}`),
		call("k", "compact_conversation", `{"summary":"did the first step"}`),
		text("compacted"),
		call("t3", "todo_write", `{"todos":[{"content":"third step","status":"in_progress"}]}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("plan and work")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("go on")); err != nil {
		t.Fatal(err)
	}
	reqs := m.Requests()
	if len(reqs) != 6 {
		t.Fatalf("%d model calls", len(reqs))
	}
	// 0: before any plan; 1, 2: after todo_write calls still in view
	if reqs[1].System != reqs[0].System || reqs[2].System != reqs[0].System {
		t.Fatalf("a plan update changed the system prompt:\n%s\n---\n%s", reqs[0].System, reqs[2].System)
	}
	// 3, 4: the todo_write calls were compacted away: the plan is in the prompt
	for _, i := range []int{3, 4} {
		if !strings.Contains(reqs[i].System, "- [in_progress] second step") || !strings.Contains(reqs[i].System, "- [completed] first step") {
			t.Fatalf("request %d: plan lost with the compacted messages:\n%s", i, reqs[i].System)
		}
	}
	// 5: a new todo_write is in view again
	if reqs[5].System != reqs[0].System {
		t.Fatalf("prompt after the new plan:\n%s", reqs[5].System)
	}
}
