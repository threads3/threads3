package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func bgEngine(t *testing.T, parent, child *fake.Model, tools ...tool.Tool) *runtime.Engine {
	t.Helper()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store:        testStore(t),
		Models:       map[string]model.Model{"parent": parent, "child": child},
		DefaultModel: "parent",
		Tools:        regWith(t, tools...),
		SubAgents: map[string]agent.Definition{
			"helper": {Name: "helper", Instructions: "help", Model: "child", Tools: []string{"block"}, Policy: policy.Config{Mode: policy.ModeFullAuto}},
		},
		Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// A parent that ends its turn while a background sub-agent still runs
// waits (subagents) instead of finishing — finishing would cancel it — and
// resumes with a notification carrying the sub-agent's result.
func TestParentWaitsForBackgroundSubagents(t *testing.T) {
	release := make(chan struct{})
	block := funcTool("block", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		select {
		case <-release:
			return tool.TextResult("released", false), nil
		case <-ctx.Done():
			return tool.Result{}, ctx.Err()
		}
	})
	child := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "block", json.RawMessage(`{}`))},
		{Message: textMsg("CHILD-RESULT-7")},
	}})
	parent := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("t1", "task", json.RawMessage(`{"description":"long running background job","prompt":"go","agent":"helper","run_in_background":true}`))},
		{Message: textMsg("started it, will report")},
		{Message: textMsg("final: child said CHILD-RESULT-7")},
	}})
	e := bgEngine(t, parent, child, block)
	def := autoDef("task", "task_output", "block") // the child may only use the parent's tools
	def.Model = "parent"
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "parent waits for its sub-agent", func() bool {
		v, _ := e.Get(context.Background(), ref.RunID)
		return v.Record.Status == store.RunWaiting && v.Record.WaitReason == store.WaitSubagents
	})
	close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	v, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil || v.Record.Status != store.RunSucceeded || v.Record.Result != "final: child said CHILD-RESULT-7" {
		t.Fatalf("parent: %s %q %v", v.Record.Status, v.Record.Result, err)
	}
	reqs := parent.Requests()
	last := reqs[len(reqs)-1].Messages
	var lastText string
	for _, b := range last[len(last)-1].Content {
		lastText += b.Text
	}
	if !strings.Contains(lastText, "background sub-agents you were waiting for have finished") || !strings.Contains(lastText, "CHILD-RESULT-7") {
		t.Fatalf("notification: %q", lastText)
	}
}

// task_output cancel stops a background sub-agent.
func TestCancelBackgroundSubagent(t *testing.T) {
	block := funcTool("block", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		<-ctx.Done()
		return tool.Result{}, ctx.Err()
	})
	child := fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("b1", "block", json.RawMessage(`{}`))}}})
	parent := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("t1", "task", json.RawMessage(`{"description":"long running background job","prompt":"go","agent":"helper","run_in_background":true}`))},
		{Message: toolMsg("t2", "task_output", json.RawMessage(`{"run_id":"latest","cancel":true}`))},
		{Message: textMsg("cancelled it")},
	}})
	e := bgEngine(t, parent, child, block)
	def := autoDef("task", "task_output", "block") // the child may only use the parent's tools
	def.Model = "parent"
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	v, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil || v.Record.Status != store.RunSucceeded {
		t.Fatalf("parent %s %v", v.Record.Status, err)
	}
	if len(v.Children) == 1 {
		if cv, _ := e.Get(context.Background(), v.Children[0].RunID); cv.Record.Error != nil {
			t.Logf("child error: %+v", cv.Record.Error)
		}
	}
	if !strings.Contains(callText(v, 1), "cancelled") || len(v.Children) != 1 {
		t.Fatalf("task_output: %q children %+v", callText(v, 1), v.Children)
	}
	cv, _ := e.Get(context.Background(), v.Children[0].RunID)
	if cv.Record.Status != store.RunCancelled {
		t.Fatalf("child %s", cv.Record.Status)
	}
	_ = schema.CodeCancelled
}
