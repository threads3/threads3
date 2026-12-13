package deep_test

import (
	"context"
	"encoding/json"
	"errors"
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

// nativeGrepBackend simulates a sandbox backend that can search large files
// remotely. The test-only implementation returns one canned match and records
// whether the filesystem middleware was able to use the native capability.
type nativeGrepBackend struct {
	deep.Backend
	used *atomic.Int32
}

func (b nativeGrepBackend) Grep(context.Context, deep.GrepQuery) ([]deep.GrepMatch, error) {
	b.used.Add(1)
	return []deep.GrepMatch{{Path: "/big.txt", Line: 1, Text: "needle"}}, nil
}

// crowdedGrepBackend returns many matches in a shadowed artifact namespace
// before one visible workspace match. When given a finite Max it truncates
// exactly as a backend is allowed to do; the visible match is the first one
// beyond that budget. This makes backend-side pre-filtering limits observable
// without depending on a particular sandbox implementation.
// leakyGrepBackend models a remote grep implementation whose error text is
// the combined command output. When grep both prints matches and then hits a
// read error, that output can contain lines from files the caller may not
// read. The filesystem must never forward such raw backend errors to the model.
type leakyGrepBackend struct {
	deep.Backend
}

func (leakyGrepBackend) Grep(context.Context, deep.GrepQuery) ([]deep.GrepMatch, error) {
	return nil, errors.New("grep exited 2: /secret.txt:1:SECRET-VALUE")
}

type crowdedGrepBackend struct {
	deep.Backend
}

func (crowdedGrepBackend) Grep(_ context.Context, q deep.GrepQuery) ([]deep.GrepMatch, error) {
	var all []deep.GrepMatch
	for i := 0; i < 2000; i++ {
		all = append(all, deep.GrepMatch{Path: "/large_tool_results/hidden.txt", Line: i + 1, Text: "needle"})
	}
	all = append(all, deep.GrepMatch{Path: "/visible.txt", Line: 1, Text: "needle"})
	if q.Max > 0 && len(all) > q.Max {
		return all[:q.Max], nil
	}
	return all, nil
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

func TestAsyncSubAgentRejectsResponseSchema(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("done")}})
	_, err := deep.New(m, deep.WithAsyncSubAgents(deep.AsyncSubAgent{
		Name: "worker", Description: "works", ResponseSchema: json.RawMessage(`{"type":"object"}`),
	}))
	if err == nil || !strings.Contains(err.Error(), "cannot declare a synchronous task response schema") {
		t.Fatalf("err=%v", err)
	}
}

// A registered response schema is host-owned: the parent does not have to copy
// it into model-generated tool JSON, and a weaker per-call schema cannot replace
// the specialist contract. The child still sees the schema and malformed or
// nonconforming answers use the ordinary correction retry.
func TestSubAgentRegisteredResponseSchemaIsAuthoritative(t *testing.T) {
	registered := json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`)
	child := fake.New(fake.Config{Steps: []fake.Step{text(`{"ok":"yes"}`), text(`{"score": 7}`)}})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"rate the plan","subagent_type":"critic","response_schema":{"type":"object"}}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "critic", Description: "rates", Model: child, ResponseSchema: registered,
	}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "t1"); got != `{"score":7}` {
		t.Fatalf("structured answer %q", got)
	}
	reqs := child.Requests()
	if len(reqs) != 2 {
		t.Fatalf("child requests=%d, want initial answer plus schema correction", len(reqs))
	}
	first := reqs[0].Messages[0].Content[0].Text
	if !strings.Contains(first, `"required":["score"]`) || strings.Contains(first, `"response_schema"`) {
		t.Fatalf("child prompt did not receive only the registered schema: %q", first)
	}
}

func TestGeneralPurposeResponseSchemaKeepsDefaultInstructions(t *testing.T) {
	registered := json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`)
	// One fake model is both parent and child because the declaration does not
	// choose a separate model. The second request is therefore the child turn.
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"rate the plan","subagent_type":"general-purpose"}`),
		text(`{"score":4}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithSubAgents(deep.SubAgent{Name: deep.GeneralPurpose, ResponseSchema: registered}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "t1"); got != `{"score":4}` {
		t.Fatalf("structured answer %q", got)
	}
	reqs := m.Requests()
	if len(reqs) != 3 || !strings.Contains(reqs[1].System, "parent agent only sees your final message") {
		t.Fatalf("requests=%d child system=%q", len(reqs), reqs[1].System)
	}
}

func TestReadyMadeSubAgentStructuredOutputSatisfiesRegisteredSchema(t *testing.T) {
	registered := json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`)
	inner := fake.New(fake.Config{Steps: []fake.Step{
		call("out1", agent.OutputName, `{"score":9}`),
	}})
	ready, err := agent.New(agent.Config{Name: "critic", Model: inner, Output: &agent.OutputSpec{Schema: registered}})
	if err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"rate the plan","subagent_type":"critic"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "critic", Description: "rates", Agent: ready, ResponseSchema: registered,
	}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "t1"); got != `{"score":9}` {
		t.Fatalf("structured answer %q", got)
	}
	if len(inner.Requests()) != 1 {
		t.Fatalf("ready-made child requests=%d, want no malformed-text correction", len(inner.Requests()))
	}
}

func TestUnschematizedSubAgentReportKeepsTextOverStructuredOutput(t *testing.T) {
	outputSchema := json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`)
	inner := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{
		Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{
			{Type: schema.BlockText, Text: "written report"},
			{Type: schema.BlockToolUse, ToolCallID: "out1", ToolName: agent.OutputName, Input: json.RawMessage(`{"score":9}`)},
		},
	}}}})
	ready, err := agent.New(agent.Config{Name: "critic", Model: inner, Output: &agent.OutputSpec{Schema: outputSchema}})
	if err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"rate the plan","subagent_type":"critic"}`),
		text("done"),
	}})
	// No task response schema is registered or supplied. The structured output
	// is therefore the child's internal final-answer mechanism, not a machine
	// contract requested by this delegation, and the historical task report
	// remains the child's written text.
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "critic", Description: "rates", Agent: ready,
	}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "t1"); got != "written report" {
		t.Fatalf("task report %q", got)
	}
}

func TestReadyMadeSubAgentStructuredOutputSurvivesSchemaCorrection(t *testing.T) {
	registered := json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`)
	// The ready-made child's own output tool is intentionally broader than the
	// delegation contract. Its first structured report is therefore well-formed
	// output but invalid for this task schema; the correction round produces a
	// second structured output rather than assistant text.
	inner := fake.New(fake.Config{Steps: []fake.Step{
		call("out1", agent.OutputName, `{"note":"unstructured"}`),
		call("out2", agent.OutputName, `{"score":9}`),
	}})
	ready, err := agent.New(agent.Config{Name: "critic", Model: inner, Output: &agent.OutputSpec{Schema: json.RawMessage(`{"type":"object"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"rate the plan","subagent_type":"critic"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "critic", Description: "rates", Agent: ready, ResponseSchema: registered,
	}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "t1"); got != `{"score":9}` {
		t.Fatalf("structured answer %q", got)
	}
	if len(inner.Requests()) != 2 {
		t.Fatalf("ready-made child requests=%d, want initial output plus correction", len(inner.Requests()))
	}
}

func TestReadyMadeSubAgentStructuredOutputSurvivesTaskReplay(t *testing.T) {
	registered := json.RawMessage(`{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}},"additionalProperties":false}`)
	store := log.NewMemory()
	inner := fake.New(fake.Config{Steps: []fake.Step{
		call("out1", agent.OutputName, `{"score":9}`),
	}})
	ready, err := agent.New(agent.Config{Name: "critic", Model: inner, Store: store, Output: &agent.OutputSpec{Schema: registered}})
	if err != nil {
		t.Fatal(err)
	}
	// Pre-populate the exact durable child thread that the parent's task call
	// will own. This is the state a process restart sees after the child output
	// committed but before the parent task result committed.
	if _, err := ready.Invoke(ctx, "t/task/t1", agent.Prompt("rate the plan")); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"rate the plan","subagent_type":"critic"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithSessionStore(store), deep.WithSubAgents(deep.SubAgent{
		Name: "critic", Description: "rates", Agent: ready, ResponseSchema: registered,
	}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "t1"); got != `{"score":9}` {
		t.Fatalf("structured answer %q", got)
	}
	if len(inner.Requests()) != 1 {
		t.Fatalf("ready-made child requests=%d, want no duplicate child turn on replay", len(inner.Requests()))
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

// A declarative read-only sub-agent inherits only inspection capabilities:
// read-only file tools and custom read-only tools remain, while shell
// execution, workspace writes and other mutating tools are removed before the
// child model sees them.
func TestReadOnlySubAgentRestrictsCapabilities(t *testing.T) {
	var inspected atomic.Int32
	inspect := tool.Func(tool.Spec{Name: "inspect_workspace", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "inspect"},
		func(context.Context, tool.Call) (tool.Result, error) {
			inspected.Add(1)
			return tool.TextResult("inspected", false), nil
		})
	writeCustom := tool.Func(tool.Spec{Name: "write_custom", Version: "1", Effect: tool.EffectWorkspaceWrite, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "write"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("wrote", false), nil })
	shell := tool.Func(tool.Spec{Name: "bash", Version: "1", Effect: tool.EffectExec, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "shell"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ran", false), nil })
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("i", "inspect_workspace", `{}`),
		text("exploration report"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect the repository","subagent_type":"explore"}`),
		text("done"),
	}})
	fileTools := append(slices.Clone(deep.FileTools), deep.ToolApplyPatch)
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(t.TempDir())),
		deep.WithFileToolDialect(deep.DialectCoding), deep.WithFileTools(fileTools...), deep.WithTools(inspect, writeCustom, shell),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", deep.Prompt("go"))
	if err != nil || res.Text() != "done" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	if inspected.Load() != 1 {
		t.Fatalf("read-only tool ran %d times", inspected.Load())
	}
	if len(child.Requests()) == 0 {
		t.Fatal("sub-agent model saw no request")
	}
	var names []string
	for _, def := range child.Requests()[0].Tools {
		names = append(names, def.Name)
	}
	for _, want := range []string{"inspect_workspace", "list_dir", "read_file", "glob", "grep"} {
		if !slices.Contains(names, want) {
			t.Fatalf("read-only capability %q missing from sub-agent tools %v", want, names)
		}
	}
	for _, blocked := range []string{"write_file", "edit_file", "delete", "apply_patch", "bash", "write_custom"} {
		if slices.Contains(names, blocked) {
			t.Fatalf("mutating capability %q visible to read-only sub-agent tools %v", blocked, names)
		}
	}
}

// An explicit per-sub-agent tool list is filtered by the same safety contract;
// ReadOnly is not merely a filter applied to inherited main-agent tools.
func TestReadOnlySubAgentFiltersExplicitToolList(t *testing.T) {
	readCustom := tool.Func(tool.Spec{Name: "read_custom", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "read"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("read", false), nil })
	writeCustom := tool.Func(tool.Spec{Name: "write_custom", Version: "1", Effect: tool.EffectWorkspaceWrite, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "write"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("wrote", false), nil })
	child := fake.New(fake.Config{Steps: []fake.Step{text("exploration report")}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true,
		Tools: []tool.Tool{readCustom, writeCustom},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(child.Requests()) == 0 {
		t.Fatal("sub-agent model saw no request")
	}
	var names []string
	for _, def := range child.Requests()[0].Tools {
		names = append(names, def.Name)
	}
	if !slices.Contains(names, "read_custom") || slices.Contains(names, "write_custom") {
		t.Fatalf("explicit read-only filtering produced tools %v", names)
	}
}

// Inherited read permission rules still apply inside a read-only sub-agent.
// This regression test uses a secret file that the parent explicitly denies
// for reads; the child must not regain access merely because ReadOnly rebuilds
// its filesystem middleware to add write denial.
func TestReadOnlySubAgentKeepsInheritedReadPermissions(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "secret.txt"), []byte("SECRET-VALUE"), 0o600); err != nil {
		t.Fatal(err)
	}
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("r", "read_file", `{"file_path":"/secret.txt"}`),
		text("tried"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"read the secret","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(dir)),
		deep.WithPermissions(deep.Deny(deep.Read, "/secret.txt")),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(child.Requests()) < 2 {
		t.Fatalf("sub-agent did not continue after read_file: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[1].Messages)
	if !strings.Contains(string(transcript), "permission denied") || strings.Contains(string(transcript), "SECRET-VALUE") {
		t.Fatalf("inherited read denial was not enforced: %s", transcript)
	}
}

// WithFilesystem may replace the backend while leaving the dialect unset. The
// global coding dialect fallback must survive ReadOnly's filesystem rebuild;
// otherwise the child sees deepagents tool names and relative paths no longer
// resolve against its workdir.
func TestReadOnlySubAgentKeepsFilesystemDialectFallback(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{text("exploration report")}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithFileToolDialect(deep.DialectCoding),
		deep.WithFilesystem(deep.FilesystemConfig{Backend: deep.FilesystemBackend(t.TempDir())}),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(child.Requests()) == 0 {
		t.Fatal("sub-agent model saw no request")
	}
	var names []string
	for _, def := range child.Requests()[0].Tools {
		names = append(names, def.Name)
	}
	if !slices.Contains(names, "list_dir") || slices.Contains(names, "ls") {
		t.Fatalf("coding dialect fallback lost: tools %v", names)
	}
}

// Reading a large amount of workspace content must not create framework
// bookkeeping files in that workspace. The content remains available through
// the thread-state large-result artifact instead.
func TestReadOnlySubAgentOffloadsLargeResultsOutsideWorkspace(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "src"), 0o755); err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("needle "+strings.Repeat("x", 400)+"\n", 300)
	if err := os.WriteFile(filepath.Join(dir, "src", "big.txt"), []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("g", "grep", `{"pattern":"needle","output_mode":"content","path":"/src"}`),
		call("r", "read_file", `{"file_path":"/large_tool_results/g"}`),
		call("ga", "grep", `{"pattern":"needle","output_mode":"content","path":"/large_tool_results"}`),
		text("inspected"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"search","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(dir)),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(child.Requests()) < 2 {
		t.Fatalf("sub-agent did not continue after grep: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[1].Messages)
	if !strings.Contains(string(transcript), "large_tool_results") {
		t.Fatalf("large grep result was not offloaded, making the artifact-location assertion meaningless: %s", transcript)
	}
	if len(child.Requests()) < 3 {
		t.Fatalf("sub-agent did not continue after reading the artifact: %d requests", len(child.Requests()))
	}
	artifactRead, _ := json.Marshal(child.Requests()[2].Messages)
	if !strings.Contains(string(artifactRead), "needle") {
		t.Fatalf("thread-state large-result artifact was not readable: %s", artifactRead)
	}
	if len(child.Requests()) < 4 {
		t.Fatalf("sub-agent did not continue after searching the artifact namespace: %d requests", len(child.Requests()))
	}
	artifactSearch, _ := json.Marshal(child.Requests()[3].Messages)
	if !strings.Contains(string(artifactSearch), "/large_tool_results/g") {
		t.Fatalf("thread-state artifact was not searchable through grep: %s", artifactSearch)
	}
	if _, err := os.Stat(filepath.Join(dir, "large_tool_results")); !os.IsNotExist(err) {
		t.Fatalf("read-only inspection wrote large-result artifacts into the workspace: %v", err)
	}
}

// Binary offload is opt-in. When it is off, the blob root must not become a
// framework-shadowed route: a workspace directory named blobs is ordinary
// user content and remains readable.
func TestReadOnlySubAgentKeepsWorkspaceBlobsVisibleWhenOffloadDisabled(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "blobs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "blobs", "visible.txt"), []byte("WORKSPACE-BLOB"), 0o600); err != nil {
		t.Fatal(err)
	}
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("r", "read_file", `{"file_path":"/blobs/visible.txt"}`),
		text("inspected"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect blobs","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(dir)),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(child.Requests()) < 2 {
		t.Fatalf("sub-agent did not continue after read_file: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[1].Messages)
	if !strings.Contains(string(transcript), "WORKSPACE-BLOB") {
		t.Fatalf("workspace blobs directory was shadowed although binary offload is disabled: %s", transcript)
	}
}

// Compaction history is framework bookkeeping, not workspace content. When a
// read-only sub-agent summarizes a long exploration, the archive must stay in
// thread state rather than creating conversation_history in the workspace.
func TestReadOnlySubAgentArchivesSummariesOutsideWorkspace(t *testing.T) {
	dir := t.TempDir()
	inspect := tool.Func(tool.Spec{Name: "inspect_workspace", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "inspect"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil })
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("i1", "inspect_workspace", `{}`),
		call("i2", "inspect_workspace", `{}`),
		call("i3", "inspect_workspace", `{}`),
		call("i4", "inspect_workspace", `{}`),
		text("inspected"),
	}})
	summarizer := fake.New(fake.Config{Steps: []fake.Step{text("summary"), text("summary"), text("summary")}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect many files","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(dir)), deep.WithTools(inspect),
		deep.WithSummarization(deep.SummarizationConfig{Trigger: 1, Model: summarizer}),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(summarizer.Requests()) == 0 {
		t.Fatal("the regression setup did not trigger summarization")
	}
	if _, err := os.Stat(filepath.Join(dir, "conversation_history")); !os.IsNotExist(err) {
		t.Fatalf("read-only inspection wrote summary archives into the workspace: %v", err)
	}
}

// Binary offload rooted at / cannot be represented as a separate bookkeeping
// namespace: every workspace path is below it. ReadOnly rejects the
// combination explicitly instead of shadowing the whole workspace.
func TestReadOnlySubAgentRejectsRootBlobOffload(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("done")}})
	_, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithFilesystem(deep.FilesystemConfig{Backend: deep.FilesystemBackend(t.TempDir()), OffloadBinary: true, BlobRoot: "/"}),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", ReadOnly: true}))
	if err == nil || !strings.Contains(err.Error(), "blob root") {
		t.Fatalf("root blob offload error: %v", err)
	}
}

// Count mode must count every matching line in a thread-state artifact. A
// finite backend-side match budget cannot express that semantic because the
// filesystem's count rendering happens after the backend returns; the budget
// is therefore removed before logical filtering rather than reported as an
// exact count.
func TestReadOnlySubAgentArtifactCountIsExact(t *testing.T) {
	dir := t.TempDir()
	big := strings.Repeat("needle "+strings.Repeat("x", 400)+"\n", 2100)
	produce := tool.Func(tool.Spec{Name: "produce_matches", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "produce matches"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult(big, false), nil })
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("p", "produce_matches", `{}`),
		call("gc", "grep", `{"pattern":"needle","output_mode":"count","path":"/large_tool_results"}`),
		text("inspected"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"count artifact matches","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(deep.FilesystemBackend(dir)), deep.WithTools(produce),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(child.Requests()) < 3 {
		t.Fatalf("sub-agent did not continue after counting artifact matches: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[2].Messages)
	if !strings.Contains(string(transcript), "/large_tool_results/p:2100") {
		t.Fatalf("artifact count was truncated instead of exact: %s", transcript)
	}
}

// A workspace backend with native remote grep must retain that capability in
// a read-only sub-agent. Otherwise the fallback scanner silently skips files
// over maxGrepFile even though the backend could have searched them.
func TestReadOnlySubAgentPreservesNativeGrep(t *testing.T) {
	dir := t.TempDir()
	big := "needle\n" + strings.Repeat("x", 4<<20)
	if err := os.WriteFile(filepath.Join(dir, "big.txt"), []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	var used atomic.Int32
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("g", "grep", `{"pattern":"needle","output_mode":"content","path":"/"}`),
		text("inspected"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"search","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(nativeGrepBackend{Backend: deep.FilesystemBackend(dir), used: &used}),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if used.Load() == 0 {
		t.Fatal("read-only filesystem lost the backend's native grep capability")
	}
	if len(child.Requests()) < 2 {
		t.Fatalf("sub-agent did not continue after grep: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[1].Messages)
	if !strings.Contains(string(transcript), "/big.txt") {
		t.Fatalf("native grep match did not reach the sub-agent: %s", transcript)
	}
}

// Native grep errors can be combined command output rather than clean error
// strings. If grep prints a denied file's matching line and then exits with a
// read error, forwarding that error would bypass the permission filter that
// successful matches receive. The model may see only a sanitized failure.
func TestReadOnlySubAgentGrepErrorDoesNotLeakDeniedContent(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "secret.txt"), []byte("SECRET-VALUE"), 0o600); err != nil {
		t.Fatal(err)
	}
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("g", "grep", `{"pattern":"SECRET","output_mode":"content","path":"/"}`),
		text("inspected"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"search","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(leakyGrepBackend{Backend: deep.FilesystemBackend(dir)}),
		deep.WithPermissions(deep.Deny(deep.Read, "/secret.txt")),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(child.Requests()) < 2 {
		t.Fatalf("sub-agent did not continue after grep: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[1].Messages)
	if strings.Contains(string(transcript), "SECRET-VALUE") {
		t.Fatalf("raw native grep error leaked denied file content: %s", transcript)
	}
	if !strings.Contains(string(transcript), "grep") {
		t.Fatalf("sanitized grep failure did not reach the sub-agent: %s", transcript)
	}
}

// Matches in shadowed artifact namespaces must not consume the backend-side
// search budget before the wrapper can remove them. The filesystem therefore
// requests an unbounded backend search and applies logical filtering first;
// visible workspace matches behind those hidden matches still reach the model.
func TestReadOnlySubAgentGrepFiltersBeforeBudgeting(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "visible.txt"), []byte("needle\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("g", "grep", `{"pattern":"needle","output_mode":"content","path":"/"}`),
		text("inspected"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"search","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithBackend(crowdedGrepBackend{Backend: deep.FilesystemBackend(dir)}),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(child.Requests()) < 2 {
		t.Fatalf("sub-agent did not continue after grep: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[1].Messages)
	if !strings.Contains(string(transcript), "/visible.txt") {
		t.Fatalf("visible match was crowded out by shadowed artifact matches: %s", transcript)
	}
	if strings.Contains(string(transcript), "hidden.txt") {
		t.Fatalf("shadowed artifact match leaked into workspace grep results: %s", transcript)
	}
}

// Middleware-injected tools cannot bypass ReadOnly merely because they were
// not part of the declarative tool list filtered at construction time.
func TestReadOnlySubAgentDeniesInjectedMutatingTool(t *testing.T) {
	var wrote atomic.Int32
	injected := tool.Func(tool.Spec{Name: "injected_write", Version: "1", Effect: tool.EffectWorkspaceWrite, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "injected write"},
		func(context.Context, tool.Call) (tool.Result, error) {
			wrote.Add(1)
			return tool.TextResult("wrote", false), nil
		})
	injector := agent.MiddlewareFuncs("inject_write", agent.MiddlewareOptions{Tools: func() []tool.Tool { return []tool.Tool{injected} }})
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("w", "injected_write", `{}`),
		text("tried"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"try to write","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true, Middleware: []agent.Middleware{injector}}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if wrote.Load() != 0 {
		t.Fatalf("injected mutating tool executed %d times", wrote.Load())
	}
	if len(child.Requests()) < 2 {
		t.Fatalf("sub-agent did not continue after the denied call: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[1].Messages)
	if !strings.Contains(string(transcript), "read-only sub-agent") {
		t.Fatalf("denial did not reach the sub-agent model: %s", transcript)
	}
}

// ReadOnly is intentionally limited to declarative sub-agents. A ready-made
// agent or function owns its execution stack, so accepting the flag there
// would promise an enforcement boundary the framework does not control.
// Recursive task delegation is denied even though the framework's task tool
// is itself declared read-only: the dynamically selected child could own
// writable tools, so the call would be an indirect escape hatch.
func TestReadOnlySubAgentDeniesRecursiveTask(t *testing.T) {
	var delegated atomic.Int32
	taskTool := tool.Func(tool.Spec{Name: "task", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`), Description: "delegate"},
		func(context.Context, tool.Call) (tool.Result, error) {
			delegated.Add(1)
			return tool.TextResult("delegated", false), nil
		})
	injector := agent.MiddlewareFuncs("inject_task", agent.MiddlewareOptions{Tools: func() []tool.Tool { return []tool.Tool{taskTool} }})
	child := fake.New(fake.Config{Steps: []fake.Step{
		call("task", "task", `{}`),
		text("tried"),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"try to delegate","subagent_type":"explore"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(),
		deep.WithSubAgents(deep.SubAgent{Name: "explore", Description: "read-only exploration", Model: child, ReadOnly: true, Middleware: []agent.Middleware{injector}}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if delegated.Load() != 0 {
		t.Fatalf("recursive task executed %d times", delegated.Load())
	}
	if len(child.Requests()) < 2 {
		t.Fatalf("sub-agent did not continue after the denied task: %d requests", len(child.Requests()))
	}
	transcript, _ := json.Marshal(child.Requests()[1].Messages)
	if !strings.Contains(string(transcript), "recursive task delegation") {
		t.Fatalf("task denial did not reach the sub-agent model: %s", transcript)
	}
}

func TestReadOnlySubAgentRejectsOpaqueImplementations(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("done")}})
	_, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "opaque", Description: "opaque", ReadOnly: true,
		Run: func(context.Context, string, string) (string, error) { return "ok", nil },
	}))
	if err == nil || !strings.Contains(err.Error(), "must be declarative") {
		t.Fatalf("read-only opaque sub-agent error: %v", err)
	}
	_, err = deep.New(m, deep.WithoutGeneralPurpose(), deep.WithAsyncSubAgents(deep.AsyncSubAgent{
		Name: "opaque-async", Description: "opaque", ReadOnly: true,
		Run: func(context.Context, string, string) (string, error) { return "ok", nil },
	}))
	if err == nil || !strings.Contains(err.Error(), "must be declarative") {
		t.Fatalf("read-only opaque async sub-agent error: %v", err)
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
