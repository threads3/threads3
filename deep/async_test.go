package deep_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/tool"
)

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func reqHas(r *model.Request, s string) bool {
	raw, _ := json.Marshal(r.Messages)
	return strings.Contains(string(raw), s)
}

func TestAsyncSubAgentReportsWhenDone(t *testing.T) {
	release := make(chan struct{})
	slow := tool.Func(tool.Spec{Name: "slow_research", Version: "1", Effect: tool.EffectReadOnly, Description: "research"},
		func(context.Context, tool.Call) (tool.Result, error) {
			<-release
			return tool.TextResult("facts", false), nil
		})
	child := fake.New(fake.Config{Steps: []fake.Step{call("r", "slow_research", `{}`), text("RESEARCH REPORT")}})
	sup := fake.New(fake.Config{Steps: []fake.Step{
		call("s", "start_async_task", `{"description":"research X","subagent_type":"researcher"}`),
		text("started, I'll tell you"),
		call("c", "check_async_task", `{"task_id":"t/async/s"}`), text("still working"),
		text("here are the results"),
	}})
	a, err := deep.New(sup, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithAsyncSubAgents(deep.AsyncSubAgent{Name: "researcher", Description: "researches", Model: child, Tools: []tool.Tool{slow}}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("research X please"))
	if err != nil || res.Text() != "started, I'll tell you" || !strings.Contains(toolText(res, "s"), "started task t/async/s") {
		t.Fatalf("%q %v %q", res.Text(), err, toolText(res, "s"))
	}
	res, _ = a.Invoke(ctx, "t", agentkit.Prompt("how is it going?"))
	if !strings.Contains(toolText(res, "c"), "running") {
		t.Fatalf("check while running: %q", toolText(res, "c"))
	}
	close(release)
	waitFor(t, func() bool { return len(child.Requests()) == 2 })
	time.Sleep(50 * time.Millisecond)
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("and now?")); err != nil {
		t.Fatal(err)
	}
	last := sup.Requests()[len(sup.Requests())-1]
	if !reqHas(last, "[background task update]") || !reqHas(last, "RESEARCH REPORT") {
		t.Fatal("finished task not reported")
	}
}

func TestAsyncSubAgentCancelAndList(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	wait := tool.Func(tool.Spec{Name: "wait", Version: "1", Effect: tool.EffectReadOnly, Description: "wait"},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			select {
			case <-block:
			case <-ctx.Done():
				return tool.Result{}, ctx.Err()
			}
			return tool.TextResult("", false), nil
		})
	child := fake.New(fake.Config{Steps: []fake.Step{call("w", "wait", `{}`)}})
	sup := fake.New(fake.Config{Steps: []fake.Step{
		call("s", "start_async_task", `{"description":"x","subagent_type":"w"}`),
		call("k", "cancel_async_task", `{"task_id":"t/async/s"}`),
		call("l", "list_async_tasks", `{}`),
		text("done"),
	}})
	a, _ := deep.New(sup, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithAsyncSubAgents(deep.AsyncSubAgent{Name: "w", Description: "waits", Model: child, Tools: []tool.Tool{wait}}))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || !strings.Contains(toolText(res, "l"), "t/async/s (w): cancelled") {
		t.Fatalf("%v list=%q", err, toolText(res, "l"))
	}
}

// A finished local task wakes the idle supervisor's task.
func TestLocalAsyncTaskWakesTheSupervisor(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{text("DONE")}})
	sup := fake.New(fake.Config{Steps: []fake.Step{
		call("s", "start_async_task", `{"description":"do it","subagent_type":"worker"}`), text("started"),
	}})
	woken := make(chan string, 1)
	a, err := deep.New(sup, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithAsyncSubAgents(deep.AsyncSubAgent{Name: "worker", Description: "works", Model: child}),
		deep.WithWake(func(_ context.Context, task string) { woken <- task }, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "sup", agentkit.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	select {
	case task := <-woken:
		if task != "sup" {
			t.Fatalf("woke %q", task)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor not woken")
	}
}

// Local and remote tasks share one path: updating a finished local task
// starts a new round whose result is reported again.
func TestLocalAsyncTaskUpdateIsReportedAgain(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{text("FIRST REPORT"), text("SECOND REPORT")}})
	sup := fake.New(fake.Config{Steps: []fake.Step{
		call("s", "start_async_task", `{"description":"do it","subagent_type":"worker"}`), text("started"),
		text("got the first"),
		call("u", "update_async_task", `{"task_id":"t/async/s","message":"again"}`), text("updated"),
		text("got the second"),
	}})
	a, err := deep.New(sup, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithAsyncSubAgents(deep.AsyncSubAgent{Name: "worker", Description: "works", Model: child}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return len(child.Requests()) == 1 })
	time.Sleep(50 * time.Millisecond)
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("status?")); err != nil {
		t.Fatal(err)
	}
	if !reqHas(sup.Requests()[len(sup.Requests())-1], "FIRST REPORT") {
		t.Fatal("first result not reported")
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("do it again")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return len(child.Requests()) == 2 })
	time.Sleep(50 * time.Millisecond)
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("and now?")); err != nil {
		t.Fatal(err)
	}
	if !reqHas(sup.Requests()[len(sup.Requests())-1], "SECOND REPORT") {
		t.Fatal("the updated task's result was not reported")
	}
}
