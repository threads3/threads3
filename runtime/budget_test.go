package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// budgetDef is a full-auto definition carrying b.
func budgetDef(b agent.Budget, tools ...string) agent.Definition {
	d := autoDef(tools...)
	d.Budget = b
	return d
}

// toolMsgUsage is a tool_use message carrying usage. The unregistered
// tool name still produces a call and a tool_result, forcing a second
// boundary where the accumulated usage is checked.
func toolMsgUsage(callID, name string, u schema.Usage) *schema.Message {
	m := toolMsg(callID, name, json.RawMessage(`{}`))
	m.Usage = &u
	return m
}

func TestBudgetMaxTurns(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("ok", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
		{Message: textMsg("never")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, echo))

	d := budgetDef(agent.Budget{MaxTurns: 1}, "echo")
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: d, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || rec.Error.Code != schema.CodeBudgetExhausted {
		t.Fatalf("error = %+v", rec.Error)
	}
	if !strings.Contains(rec.Error.Message, "max_turns") {
		t.Fatalf("message %q lacks dimension", rec.Error.Message)
	}
}

func TestBudgetMaxInputTokens(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsgUsage("c1", "x", schema.Usage{
			Known: true, InputTokens: 60})},
		{Message: textMsg("never")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, tool.NewRegistry())

	d := budgetDef(agent.Budget{MaxInputTokens: 50})
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: d, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || rec.Error.Code != schema.CodeBudgetExhausted ||
		!strings.Contains(rec.Error.Message, "max_input_tokens") {
		t.Fatalf("error = %+v", rec.Error)
	}
}

func TestBudgetMaxOutputTokens(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsgUsage("c1", "x", schema.Usage{
			Known: true, OutputTokens: 80})},
		{Message: textMsg("never")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, tool.NewRegistry())

	d := budgetDef(agent.Budget{MaxOutputTokens: 50})
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: d, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || rec.Error.Code != schema.CodeBudgetExhausted ||
		!strings.Contains(rec.Error.Message, "max_output_tokens") {
		t.Fatalf("error = %+v", rec.Error)
	}
}

func TestBudgetMaxActiveTime(t *testing.T) {
	// The fake clock jumps forward between turns so ActiveTime accrues.
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	clock := func() time.Time { return time.Unix(0, now.Load()) }

	slow := funcTool("spin", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		now.Add(int64(2 * time.Second))
		return tool.TextResult("ok", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "spin", json.RawMessage(`{}`))},
		{Message: textMsg("never")},
	}})
	st := testStore(t)
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  regWith(t, slow), Workdir: t.TempDir(),
		Retry: fastRetry(), Clock: clock,
	})
	if err != nil {
		t.Fatalf("runtime.New: %v", err)
	}
	t.Cleanup(func() { e.Close() })

	d := budgetDef(agent.Budget{MaxActiveTime: time.Second}, "spin")
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: d, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || rec.Error.Code != schema.CodeBudgetExhausted ||
		!strings.Contains(rec.Error.Message, "max_active_time") {
		t.Fatalf("error = %+v", rec.Error)
	}
	if rec.ActiveTime < 2*time.Second {
		t.Fatalf("ActiveTime = %s, want >= 2s", rec.ActiveTime)
	}
}

func TestBudgetUnknownUsage(t *testing.T) {
	// Usage never reported: the run still succeeds and emits exactly one
	// budget.updated(usage_unknown) event even with token budgets set.
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("all done")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, tool.NewRegistry())

	d := budgetDef(agent.Budget{MaxInputTokens: 1, MaxOutputTokens: 1})
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: d, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)

	evs, err := e.ReadEvents(context.Background(), ref.RunID, 0, 1000)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	n := 0
	for _, ev := range evs {
		if ev.Type == schema.EventBudgetUpdated {
			n++
			var d struct {
				UsageUnknown bool `json:"usage_unknown"`
			}
			if err := json.Unmarshal(ev.Data, &d); err != nil || !d.UsageUnknown {
				t.Fatalf("budget.updated data = %s", ev.Data)
			}
		}
	}
	if n != 1 {
		t.Fatalf("budget.updated count = %d, want 1", n)
	}
}
