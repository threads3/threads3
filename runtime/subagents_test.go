package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func collabEngine(t *testing.T, rm model.Model, src func(scope, name string) (agent.Definition, bool), tools ...tool.Tool) *runtime.Engine {
	t.Helper()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": rm},
		Tools:  regWith(t, tools...), Workdir: t.TempDir(), Retry: fastRetry(),
		SubAgentSource: src,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// TestSubAgentAllowlist: with SubAgents set, `task` only spawns listed
// names; the listed collaborator comes from SubAgentSource and keeps its
// own tool set (no intersection with the parent) while sandbox and
// policy still only tighten.
func TestSubAgentAllowlist(t *testing.T) {
	probe := funcTool("probe", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("probed", false), nil
	})
	rm := &routingModel{fn: func(req *model.Request) model.Stream {
		switch lastUserText(req) {
		case "go":
			return &oneShot{msg: toolMsg("t-bad", "task", json.RawMessage(
				`{"description":"ask the stranger agent","prompt":"x","agent":"stranger"}`))}
		case "probed":
			return text("collab done")
		case "kid":
			return &oneShot{msg: toolMsg("p1", "probe", json.RawMessage(`{}`))}
		}
		// after the rejected task call the parent delegates to the allowed agent
		for _, m := range req.Messages {
			for _, b := range m.Content {
				if b.Type == schema.BlockToolResult && b.ToolCallID == "t-ok" {
					return text("parent done")
				}
			}
		}
		for _, m := range req.Messages {
			for _, b := range m.Content {
				if b.Type == schema.BlockToolResult && b.ToolCallID == "t-bad" {
					for _, c := range b.Content {
						if strings.Contains(c.Text, "not allowed") {
							return &oneShot{msg: toolMsg("t-ok", "task", json.RawMessage(
								`{"description":"ask the helper agent","prompt":"kid","agent":"helper"}`))}
						}
					}
				}
			}
		}
		return text("parent done")
	}}
	src := func(scope, name string) (agent.Definition, bool) {
		if name != "helper" {
			return agent.Definition{}, false
		}
		return agent.Definition{Name: "helper", Instructions: "h", Tools: []string{"probe"},
			Sandbox: sandbox.ModeNone, Policy: policy.Config{Mode: policy.ModeFullAuto}}, true
	}
	e := collabEngine(t, rm, src, probe)
	parent := agent.Definition{Name: "boss", Instructions: "b", Tools: []string{"task"}, Model: "fake",
		SubAgents: []string{"helper"}, Sandbox: sandbox.ModeReadOnly,
		Policy: policy.Config{Mode: policy.ModeAutoEdit}}
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: parent, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	var rejected bool
	for _, c := range v.Calls {
		if c.CallID == "t-bad" && c.Result != nil && c.Result.IsError &&
			strings.Contains(c.Result.Content[0].Text, "not allowed") {
			rejected = true
		}
	}
	if !rejected {
		t.Fatalf("task for a name outside the allowlist was not rejected: %+v", v.Calls)
	}
	if len(v.Children) != 1 || v.Children[0].AgentName != "helper" && v.Children[0].Status != store.RunSucceeded {
		t.Fatalf("children = %+v", v.Children)
	}
	cv, _ := e.Get(context.Background(), v.Children[0].RunID)
	d := cv.Record.Definition
	if len(d.Tools) != 1 || d.Tools[0] != "probe" {
		t.Fatalf("collaborator tools = %v, want its own [probe] (not intersected with the parent)", d.Tools)
	}
	if d.Sandbox != sandbox.ModeReadOnly || d.Policy.Mode != policy.ModeAutoEdit {
		t.Fatalf("child sandbox/policy = %s/%s, want tightened to parent's", d.Sandbox, d.Policy.Mode)
	}
}

// TestSubAgentGeneralNeedsAllowlist: general is only available when the
// allowlist names it.
func TestSubAgentGeneralNeedsAllowlist(t *testing.T) {
	rm := &routingModel{fn: func(req *model.Request) model.Stream {
		if lastUserText(req) == "go" {
			return &oneShot{msg: toolMsg("g1", "task", json.RawMessage(
				`{"description":"do some general work","prompt":"x"}`))}
		}
		return text("done")
	}}
	e := collabEngine(t, rm, nil)
	parent := agent.Definition{Name: "boss", Instructions: "b", Tools: []string{"task"}, Model: "fake",
		SubAgents: []string{"helper"}, Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: parent, Input: runtime.TextInput("go")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if len(v.Children) != 0 || v.Calls[0].Result == nil || !v.Calls[0].Result.IsError {
		t.Fatalf("general spawned outside the allowlist: children=%d call=%+v", len(v.Children), v.Calls[0])
	}
}

// TestMemoryInjectionRequiresMemoryTool: a definition without any
// memory_* tool never receives the <memories> block.
func TestMemoryInjectionRequiresMemoryTool(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)
	mem := memory.NewProjectStore(st, "local")
	if _, err := mem.Add(ctx, memory.Entry{Kind: memory.KindProject, Content: "secret preference"}); err != nil {
		t.Fatal(err)
	}
	rm := &routingModel{fn: func(req *model.Request) model.Stream { return text("ok") }}
	e, err := runtime.New(ctx, runtime.Config{
		Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": rm},
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Retry: fastRetry(), Memory: mem,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	run := func(def agent.Definition) string {
		ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
		if err != nil {
			t.Fatal(err)
		}
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		v, _ := e.Get(ctx, ref.RunID)
		var b strings.Builder
		for _, bl := range v.Messages[0].Message.Content {
			b.WriteString(bl.Text)
		}
		return b.String()
	}
	if got := run(autoDef()); strings.Contains(got, "secret preference") {
		t.Fatalf("memory injected without memory tools: %q", got)
	}
	if got := run(memDef()); !strings.Contains(got, "secret preference") {
		t.Fatalf("memory not injected with memory tools: %q", got)
	}
}

func TestParallelSamePathFileMutationDenied(t *testing.T) {
	var writes atomic.Int32
	wf := funcTool("write_file", tool.EffectWorkspaceWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		writes.Add(1)
		return tool.TextResult("wrote", false), nil
	})
	ef := funcTool("edit_file", tool.EffectWorkspaceWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		writes.Add(1)
		return tool.TextResult("edited", false), nil
	})
	dupTurn := fake.Step{Message: &schema.Message{
		ID: "m-dup", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "write_file", Input: json.RawMessage(`{"path":"./a/b.go","content":"1"}`)},
			{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: "edit_file", Input: json.RawMessage(`{"path":"a/b.go","old_string":"1","new_string":"2"}`)},
		},
	}}
	st := testStore(t)
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: []fake.Step{dupTurn, {Message: textMsg("done")}}})},
		DefaultModel: "fake", Tools: regWith(t, wf, ef), Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("write_file", "edit_file"), Input: runtime.TextInput("edit"),
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if writes.Load() != 1 || len(v.Calls) != 2 || v.Calls[0].Status != store.CallSucceeded || v.Calls[1].Status != store.CallDenied || !strings.Contains(callText(v, 1), "parallel file mutations") {
		t.Fatalf("writes=%d calls=%+v", writes.Load(), v.Calls)
	}
}

func TestSubagentForkAndBackgroundTaskOutput(t *testing.T) {
	st := testStore(t)
	childModel := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("child report from forked context")}}})
	parentSteps := []fake.Step{
		{Message: toolMsg("t1", "task", json.RawMessage(`{"description":"analyze parent context","prompt":"summarize it","agent":"helper","mode":"fork","run_in_background":true}`))},
		{Message: toolMsg("t2", "task_output", json.RawMessage(`{"run_id":"latest","wait":true}`))},
		{Message: textMsg("parent done")},
	}
	parentModel := fake.New(fake.Config{Steps: parentSteps})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st,
		Models: map[string]model.Model{
			"parent": parentModel,
			"child":  childModel,
		},
		DefaultModel: "parent",
		Tools:        tool.NewRegistry(),
		SubAgents: map[string]agent.Definition{
			"helper": {Name: "helper", Instructions: "help", Model: "child", Policy: policy.Config{Mode: policy.ModeFullAuto}},
		},
		Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	def := autoDef("task")
	def.Model = "parent"
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: def, Input: runtime.TextInput("PARENT-SECRET-FACT-42"),
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Record.Status != store.RunSucceeded || !strings.Contains(callText(v, 1), "child report from forked context") {
		t.Fatalf("status=%s calls=%+v", v.Record.Status, v.Calls)
	}
	creqs := childModel.Requests()
	if len(creqs) != 1 || !strings.Contains(creqs[0].Messages[0].Content[0].Text, "PARENT-SECRET-FACT-42") || !strings.Contains(creqs[0].Messages[0].Content[0].Text, "<forked_context>") {
		t.Fatalf("child did not receive forked context: %+v", creqs[0].Messages)
	}
}
