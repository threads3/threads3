package prebuilt_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

var ctx = context.Background()

func text(s string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func calls(cs ...[3]string) fake.Step {
	m := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse}
	for _, c := range cs {
		m.Content = append(m.Content, schema.Block{Type: schema.BlockToolUse, ToolCallID: c[0], ToolName: c[1], Input: json.RawMessage(c[2])})
	}
	return fake.Step{Message: m}
}

func counted(name string, eff tool.Effect, runs *atomic.Int32, out func(int32) (tool.Result, error)) tool.Tool {
	return tool.Func(tool.Spec{Name: name, Version: "1", Effect: eff, Description: name},
		func(context.Context, tool.Call) (tool.Result, error) { return out(runs.Add(1)) })
}

func results(res *agentkit.Result) []schema.Block {
	var out []schema.Block
	for _, m := range res.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult {
				out = append(out, b)
			}
		}
	}
	return out
}

func TestToolCallLimitCountsInOrder(t *testing.T) {
	var runs atomic.Int32
	lookup := counted("lookup", tool.EffectReadOnly, &runs, func(int32) (tool.Result, error) { return tool.TextResult("found", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"a", "lookup", `{}`}, [3]string{"b", "lookup", `{}`}), // parallel: only the first runs
		calls([3]string{"c", "lookup", `{}`}),                                 // still over the run limit
		text("done"),
		calls([3]string{"d", "lookup", `{}`}), // new run: allowed, thread limit 2 now reached
		calls([3]string{"e", "lookup", `{}`}),
		text("done again"),
	}})
	a, _ := agentkit.New(m, agentkit.WithTools(lookup), agentkit.WithMiddleware(
		prebuilt.ToolCallLimit(prebuilt.ToolCallLimitConfig{Run: map[string]int{"look*": 1}, Thread: map[string]int{"*": 2}})))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || runs.Load() != 1 {
		t.Fatalf("first run: %v runs=%d", err, runs.Load())
	}
	rs := results(res)
	if len(rs) != 3 || rs[0].IsError || !rs[1].IsError || !rs[2].IsError {
		t.Fatalf("first run results: %+v", rs)
	}
	res, err = a.Invoke(ctx, "t", agentkit.Prompt("again"))
	if err != nil || runs.Load() != 2 {
		t.Fatalf("second run: %v runs=%d", err, runs.Load())
	}
	if rs = results(res); rs[len(rs)-2].IsError || !rs[len(rs)-1].IsError {
		t.Fatalf("second run results: %+v", rs[len(rs)-2:])
	}
	// a third run: the run limit is fresh, the thread limit (2) is spent
	snap, _ := a.State(ctx, "t")
	msgs := append(agentkit.Messages.Get(snap.State), agentkit.UserText("third"), schema.Message{ID: "m-f", Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "f", ToolName: "lookup", Input: json.RawMessage(`{}`)}}})
	limit := prebuilt.ToolCallLimit(prebuilt.ToolCallLimitConfig{Run: map[string]int{"look*": 1}, Thread: map[string]int{"*": 2}}).(agentkit.WrapToolCallHook)
	out, _ := limit.WrapToolCall(ctx, &agentkit.ToolCall{ID: "f", Name: "lookup", State: kernel.State{}.With(agentkit.Messages.Set(msgs))},
		func(context.Context, *agentkit.ToolCall) (tool.Result, error) {
			return tool.TextResult("ran", false), nil
		})
	if !out.IsError || !strings.Contains(textOf(out.Content), "conversation") {
		t.Fatalf("thread limit: %+v", out)
	}
}

func textOf(bs []schema.Block) string {
	var s string
	for _, b := range bs {
		s += b.Text
	}
	return s
}

func TestToolRetryAndError(t *testing.T) {
	var flaky, write atomic.Int32
	flakyTool := counted("flaky", tool.EffectReadOnly, &flaky, func(n int32) (tool.Result, error) {
		if n < 3 {
			return tool.TextResult("503 service unavailable", true), nil
		}
		return tool.TextResult("ok", false), nil
	})
	writeTool := counted("write", tool.EffectExternalWrite, &write, func(int32) (tool.Result, error) { return tool.Result{}, errors.New("boom") })
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"a", "flaky", `{}`}, [3]string{"b", "write", `{}`}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(flakyTool, writeTool), agentkit.WithMiddleware(
		prebuilt.ToolError(func(c *agentkit.ToolCall, err error) string { return "custom: " + err.Error() }),
		prebuilt.ToolRetry(prebuilt.ToolRetryConfig{Backoff: time.Millisecond})))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil || flaky.Load() != 3 || write.Load() != 1 {
		t.Fatalf("%v flaky=%d write=%d", err, flaky.Load(), write.Load())
	}
	rs := results(res)
	if rs[0].IsError || !rs[1].IsError || textOf(rs[1].Content) != "custom: boom" {
		t.Fatalf("results: %+v", rs)
	}
}

func TestModelRefusalFallsBack(t *testing.T) {
	refusal := fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopRefusal,
		Content: []schema.Block{{Type: schema.BlockText, Text: "I can't"}}}}
	primary := fake.New(fake.Config{Steps: []fake.Step{refusal}})
	backup := fake.New(fake.Config{Steps: []fake.Step{text("from backup")}})
	a, _ := agentkit.New(primary, agentkit.WithMiddleware(agentkit.ModelFallback(backup), prebuilt.ModelRefusal(false)))
	if got, err := a.Run(ctx, "q"); err != nil || got != "from backup" {
		t.Fatalf("%q %v", got, err)
	}
	only := fake.New(fake.Config{Steps: []fake.Step{refusal}})
	a2, _ := agentkit.New(only, agentkit.WithMiddleware(prebuilt.ModelRefusal(false)))
	if _, err := a2.Run(ctx, "q"); !errors.Is(err, prebuilt.ErrModelRefused) {
		t.Fatalf("err = %v", err)
	}
	keep := fake.New(fake.Config{Steps: []fake.Step{refusal}})
	a3, _ := agentkit.New(keep, agentkit.WithMiddleware(prebuilt.ModelRefusal(true)))
	if got, err := a3.Run(ctx, "q"); err != nil || got != "I can't" {
		t.Fatalf("keep: %q %v", got, err)
	}
}

func TestToolEmulator(t *testing.T) {
	var runs atomic.Int32
	send := counted("send_mail", tool.EffectExternalWrite, &runs, func(int32) (tool.Result, error) { return tool.TextResult("sent", false), nil })
	emu := fake.New(fake.Config{Steps: []fake.Step{text("message queued (emulated)")}})
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"a", "send_mail", `{"to":"x"}`}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(send), agentkit.WithMiddleware(prebuilt.ToolEmulator(emu, "send_*")))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil || runs.Load() != 0 || textOf(results(res)[0].Content) != "message queued (emulated)" {
		t.Fatalf("%v runs=%d", err, runs.Load())
	}
}

func TestToolMiddlewareContracts(t *testing.T) {
	for _, mw := range []agentkit.Middleware{
		prebuilt.ToolCallLimit(prebuilt.ToolCallLimitConfig{Run: map[string]int{"*": 1}}),
		prebuilt.ToolRetry(prebuilt.ToolRetryConfig{Backoff: time.Millisecond}),
		prebuilt.ToolError(nil),
		prebuilt.ModelRefusal(false),
	} {
		t.Run(mw.Name(), func(t *testing.T) { mwtest.Check(t, mw) })
	}
}

func TestBudgetWrapsUp(t *testing.T) {
	var runs atomic.Int32
	lookup := counted("lookup", tool.EffectReadOnly, &runs, func(int32) (tool.Result, error) { return tool.TextResult("x", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"a", "lookup", `{}`}), calls([3]string{"b", "lookup", `{}`}), text("done so far: two lookups; remaining: the rest")}})
	a, _ := agentkit.New(m, agentkit.WithTools(lookup), agentkit.WithMiddleware(prebuilt.Budget(prebuilt.BudgetConfig{MaxTurns: 2})))
	got, err := a.Run(ctx, "go")
	if err != nil || runs.Load() != 2 || !strings.HasPrefix(got, "done so far") {
		t.Fatalf("%q %v runs=%d", got, err, runs.Load())
	}
	last := m.Requests()[2]
	if len(last.Tools) != 0 || !strings.Contains(reqText(last), "budget for this task is exhausted") {
		t.Fatal("wrap-up call has tools or no note")
	}
	mwtest.Check(t, prebuilt.Budget(prebuilt.BudgetConfig{MaxTurns: 1}))
}
