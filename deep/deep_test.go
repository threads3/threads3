package deep_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/vault"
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

func toolText(r *agent.Result, callID string) string {
	for _, m := range r.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && b.ToolCallID == callID {
				return schema.Text(b.Content)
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
	a, err := deep.New(m, deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t1", deep.Prompt("take notes"))
	if err != nil || res.Text() != "saved" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	entries, err := a.Entries(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if files := deep.Files.Get(entries); files["/notes/a.md"] == nil || files["/notes/a.md"].Content != "hello\nworld\n" {
		t.Fatalf("files = %v", files)
	}
	if !strings.Contains(toolText(res, "r"), "world") {
		t.Fatalf("read = %q", toolText(res, "r"))
	}
	todos, _, err := deep.Todos.Get(entries)
	if err != nil {
		t.Fatal(err)
	}
	if len(todos) != 1 || todos[0].Status != "in_progress" {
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
	b, _ := deep.New(m2, deep.WithoutGeneralPurpose())
	res, _ = b.Invoke(ctx, "other", deep.Prompt("read"))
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
	a, err := deep.New(m, deep.WithTools(send), deep.WithInterruptOn("send_email"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("tell the team"))
	if err != nil || !res.Interrupted() {
		t.Fatalf("%+v %v", res, err)
	}
	reqs := deep.Requests(res)
	if len(reqs) != 1 {
		t.Fatalf("requests = %v", reqs)
	}
	for _, r := range reqs {
		if r.Agent != deep.GeneralPurpose || len(r.Nested) != 1 {
			t.Fatalf("request = %+v", r)
		}
	}
	answers := deep.ApproveAll(res)
	res = nil
	var childResults, childReplies, replayedCalls int
	for ev, err := range a.ResumeStream(ctx, "t", answers) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == agent.EventResult {
			res = ev.Result
		}
		if ev.Kind != agent.EventMessage || ev.Message == nil || ev.Task != "p1" || ev.Agent != deep.GeneralPurpose {
			continue
		}
		for _, block := range ev.Message.Content {
			switch {
			case block.Type == schema.BlockToolResult && block.ToolCallID == "c1" && !block.IsError:
				childResults++
			case block.Type == schema.BlockText && block.Text == "child: email sent":
				childReplies++
			case block.Type == schema.BlockToolUse && block.ToolCallID == "c1":
				replayedCalls++
			}
		}
	}
	if res == nil || res.Text() != "parent: all done" || sent.Load() != 1 {
		t.Fatalf("resume result %+v, sent=%d", res, sent.Load())
	}
	if childResults != 1 || childReplies != 1 || replayedCalls != 0 {
		t.Fatalf("child events: %d tool results, %d replies, %d replayed calls", childResults, childReplies, replayedCalls)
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
	a, err := deep.New(m)
	if err != nil {
		t.Fatal(err)
	}
	var childText, parentText strings.Builder
	childMsgs := 0
	for ev, err := range a.Stream(ctx, "t", deep.Prompt("split it")) {
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case ev.Agent == deep.GeneralPurpose && ev.Kind == deep.EventText:
			childText.WriteString(ev.Text)
		case ev.Agent == deep.GeneralPurpose && ev.Kind == deep.EventMessage && ev.Message != nil && ev.Message.Role == schema.RoleAssistant:
			childMsgs++
		case ev.Agent != deep.GeneralPurpose && ev.Kind == deep.EventText:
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
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(root)))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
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

func TestTaskPreservesSecretTemplatesInChildPrompt(t *testing.T) {
	t.Setenv("THREADS3_SECRET_GITHUB", "ghp_child_prompt_secret")
	var childPrompt string
	childModel := model.FromFunc(model.Info{Provider: "test", Model: "child"}, model.Capabilities{}, func(_ context.Context, req *model.Request) (*schema.Message, error) {
		childPrompt = schema.Text(req.Messages[len(req.Messages)-1].Content)
		return &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText, Text: "report"}}}, nil
	})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"use {{secret:github}}","subagent_type":"worker"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithoutSummarization(), deep.WithVault(vault.EnvVault("THREADS3_SECRET_")),
		deep.WithSubAgents(deep.SubAgent{Name: "worker", Description: "works", Model: childModel}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "task-secret-template", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(childPrompt, "{{secret:github}}") || strings.Contains(childPrompt, "ghp_child_prompt_secret") {
		t.Fatalf("child prompt %q", childPrompt)
	}
}

func TestSubAgentCompactionArchivesHistory(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "write_file", `{"file_path":"/notes.md","content":"x"}`),
		text("SUMMARY"),
		text("report"),
	}})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"work","subagent_type":"worker"}`),
		text("done"),
	}})
	store := log.NewMemory()
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithoutSummarization(), deep.WithSessionStore(store), deep.WithSubAgents(deep.SubAgent{Name: "worker", Description: "works", Model: child}),
		deep.WithSummarization(deep.SummarizationConfig{Trigger: 1, KeepMessages: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "subarchive", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	ui, err := deep.ThreadUIState(ctx, a, "subarchive/task/t1")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(ui.Files, func(p string) bool { return strings.HasPrefix(p, "/conversation_history/") }) {
		t.Fatalf("child archive files %v", ui.Files)
	}
}

func TestSummarizationFoldsRequests(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("a1"), text("SUMMARY"), text("a2")}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithSummarization(deep.SummarizationConfig{Trigger: 1, KeepMessages: 1}))
	if err != nil {
		t.Fatal(err)
	}
	// Turn 2 folds [q1, a1] into a summary in the request; the thread keeps all.
	a.Invoke(ctx, "t", deep.Prompt("q1"))
	res, err := a.Invoke(ctx, "t", deep.Prompt("q2"))
	if err != nil || res.Text() != "a2" || len(res.Messages) != 3 {
		t.Fatalf("%q %v %d messages", res.Text(), err, len(res.Messages))
	}
	req := m.Requests()[2]
	if len(req.Messages) != 2 || !strings.Contains(schema.Text(req.Messages[0].Content), "SUMMARY") {
		t.Fatalf("request not folded: %d messages", len(req.Messages))
	}
}

func TestSummarizationUsageIsPersistedWithModel(t *testing.T) {
	withUsage := func(step fake.Step, in, out int64) fake.Step {
		step.Message.Usage = &schema.Usage{InputTokens: in, OutputTokens: out, Known: true}
		step.Message.Model = "fake:summary-exact"
		return step
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		text("a1"), withUsage(text("SUMMARY"), 21, 4), text("a2"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithSummarization(deep.SummarizationConfig{Trigger: 1, KeepMessages: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "usage-summary", deep.Prompt("q1")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "usage-summary", deep.Prompt("q2")); err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(ctx, "usage-summary")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range entries {
		if e.Type != log.Usage.Name() {
			continue
		}
		d, err := log.Usage.Decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if d.Kind == "auxiliary" && d.Model == "fake:summary-exact" && d.Usage.InputTokens == 21 && d.Usage.OutputTokens == 4 {
			found = true
		}
	}
	if !found {
		t.Fatal("summarizer usage entry not persisted with model")
	}
}

func TestMemoizedSummarizationUsageIsReportedOnRetry(t *testing.T) {
	summary := text("SUMMARY")
	summary.Message.Usage = &schema.Usage{InputTokens: 21, OutputTokens: 4, Known: true}
	answer := text("a2")
	answer.Message.Usage = &schema.Usage{InputTokens: 5, OutputTokens: 1, Known: true}
	m := fake.New(fake.Config{Steps: []fake.Step{
		text("a1"), summary,
		{Err: schema.Errorf(schema.CodeProviderUnavailable, "main model crashed")},
		answer,
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithSummarization(deep.SummarizationConfig{Trigger: 1, KeepMessages: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "usage-summary-retry", deep.Prompt("q1")); err != nil {
		t.Fatal(err)
	}
	failed, err := a.Invoke(ctx, "usage-summary-retry", deep.Prompt("q2"))
	if err == nil {
		t.Fatal("first main-model attempt unexpectedly succeeded")
	}
	if failed.Usage == nil || failed.Usage.InputTokens != 21 || failed.Usage.OutputTokens != 4 {
		t.Fatalf("failed attempt usage %+v", failed.Usage)
	}
	res, err := a.Continue(ctx, "usage-summary-retry")
	if err != nil || res.Text() != "a2" {
		t.Fatalf("retry %q %v", res.Text(), err)
	}
	if res.Usage == nil || res.Usage.InputTokens != 5 || res.Usage.OutputTokens != 1 {
		t.Fatalf("retry double-counted memoized summary: %+v", res.Usage)
	}
	if got := len(m.Requests()); got != 4 {
		t.Fatalf("memoized summarize re-executed: %d model requests", got)
	}
	entries, err := a.Entries(ctx, "usage-summary-retry")
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, e := range entries {
		if e.Type != log.Usage.Name() {
			continue
		}
		d, err := log.Usage.Decode(e)
		if err == nil && d.Kind == "auxiliary" && d.Model == "fake:fake" && d.Usage.InputTokens == 21 {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("memoized summarizer usage entries = %d, want 1", count)
	}
}

func TestReplaceBuiltinByName(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("x")}})
	replacement := agent.MiddlewareFuncs(deep.NameTodoList, agent.MiddlewareOptions{Prompt: func(agent.PromptContext) string { return "CUSTOM PLAN" }})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithMiddleware(replacement))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if info := a.Chain(); len(info.Entries) == 0 || info.Entries[0].Name != deep.NameTodoList {
		t.Fatalf("chain = %+v", info.Entries)
	}
	a.Invoke(ctx, "", deep.Prompt("x"))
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

// Parallel sub-agent tasks stream apart: each has its own start, messages
// and end, attributed by task id.
func TestStreamByTask(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "t1", ToolName: "task", Input: json.RawMessage(`{"description":"A","subagent_type":"general-purpose"}`)},
			{Type: schema.BlockToolUse, ToolCallID: "t2", ToolName: "task", Input: json.RawMessage(`{"description":"B","subagent_type":"general-purpose"}`)}}}},
		text("report"), text("report"), text("merged"),
	}})
	a, _ := deep.New(m)
	starts, ends, msgs := map[string]string{}, map[string]string{}, map[string]int{}
	for te, err := range deep.ByTask(a.Stream(ctx, "t", deep.Prompt("go"))) {
		if err != nil {
			t.Fatal(err)
		}
		switch te.Event.Kind {
		case deep.EventSubagentStart:
			starts[te.Task] = te.Event.Text
		case deep.EventSubagentEnd:
			ends[te.Task] = te.Event.Text
		case deep.EventMessage:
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
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{Name: "critic", Description: "rates", Model: child}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("SECRET-PLAN-42: ship on Monday"))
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
	ready, err := agent.New(agent.Config{Name: "reviewer", Model: inner})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"review","subagent_type":"reviewer"}`),
		call("t2", "task", `{"description":"compute","subagent_type":"pipeline"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithSubAgents(
		deep.SubAgent{Name: "reviewer", Description: "reviews", Agent: ready},
		deep.SubAgent{Name: "pipeline", Description: "a workflow", Run: func(_ context.Context, thread, prompt string) (string, error) {
			calls++
			return "pipeline: " + prompt, nil
		}}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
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
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithBackend(b), deep.WithSubAgents(deep.SubAgent{
		Name: "reader", Description: "reads only", Model: child,
		Permissions: []deep.Permission{deep.Deny([]deep.Operation{deep.OpWrite}, "/**")}}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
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
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithInterruptOn("write_file"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil || len(res.Pending) != 1 {
		t.Fatalf("%v %d", err, len(res.Pending))
	}
	u, err := deep.ThreadUIState(ctx, a, "t")
	if err != nil || len(u.Todos) != 1 || len(u.Approvals) != 1 || len(u.Files) != 0 {
		t.Fatalf("%+v %v", u, err)
	}
	for len(res.Pending) > 0 {
		if res, err = a.Resume(ctx, "t", deep.ApproveAll(res)); err != nil {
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
	store := log.NewMemory()
	a, err := deep.New(m, deep.WithSessionStore(store), deep.WithRequestLog())
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("delegate"))
	if err != nil {
		t.Fatal(err)
	}
	count := func(thread string) int {
		h, err := store.Open(ctx, thread, log.ReadOnly)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		es, err := log.All(ctx, h)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, e := range es {
			if e.Type == "agent.model_exchange" {
				n++
			}
		}
		return n
	}
	if count(res.Thread) == 0 || count(res.Thread+"/task/t1") == 0 {
		t.Fatalf("parent/child model exchanges = %d/%d", count(res.Thread), count(res.Thread+"/task/t1"))
	}
}

func TestPlanKeepsSystemPromptStable(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "todo_write", `{"todos":[{"content":"first step","status":"in_progress"}]}`),
		call("t2", "todo_write", `{"todos":[{"content":"first step","status":"completed"},{"content":"second step","status":"in_progress"}]}`),
		call("k", "compact_conversation", `{"summary":"did the first step"}`),
		text("compacted"),
		call("t3", "todo_write", `{"todos":[{"content":"third step","status":"in_progress"}]}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("plan and work")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go on")); err != nil {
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
