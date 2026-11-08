package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// TestBudgetWrapUp: when max_turns is reached the agent gets exactly one
// tool-free turn; its text becomes the run Result, the run still fails
// with budget_exhausted, and a stray tool_use in the wrap-up is dropped.
func TestBudgetWrapUp(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("ok", false), nil
	})
	wrap := textMsg("Status: tried twice; the two tests conflict.")
	wrap.Content = append(wrap.Content, schema.Block{Type: schema.BlockToolUse,
		ToolCallID: "stray", ToolName: "echo", Input: json.RawMessage(`{}`)})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
		{Message: toolMsg("c2", "echo", json.RawMessage(`{}`))},
		{Message: wrap},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t, echo))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: budgetDef(agent.Budget{MaxTurns: 2}, "echo"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || rec.Error.Code != schema.CodeBudgetExhausted {
		t.Fatalf("error = %+v", rec.Error)
	}
	if !strings.Contains(rec.Result, "conflict") {
		t.Fatalf("result = %q, want the wrap-up summary", rec.Result)
	}
	reqs := fm.Requests()
	if len(reqs) != 3 {
		t.Fatalf("model calls = %d, want 2 turns + 1 wrap-up", len(reqs))
	}
	last := reqs[2]
	if last.ToolChoice != "none" || last.MaxOutputTokens == 0 || len(last.Tools) != 0 {
		t.Fatalf("wrap-up request: tool_choice=%q max_out=%d tools=%d",
			last.ToolChoice, last.MaxOutputTokens, len(last.Tools))
	}
	// History is flattened: no tool blocks reach the provider.
	for _, m := range last.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolUse || b.Type == schema.BlockToolResult {
				t.Fatalf("wrap-up history still carries %s blocks", b.Type)
			}
		}
	}
	lm := last.Messages[len(last.Messages)-1]
	if lm.Role != schema.RoleUser || !strings.Contains(lm.Content[len(lm.Content)-1].Text, "cannot call any more tools") {
		t.Fatalf("wrap-up instruction missing: %+v", lm)
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	msgs := viewMessages(v)
	assertProtocolValid(t, msgs)
	final := msgs[len(msgs)-1]
	for _, b := range final.Content {
		if b.Type == schema.BlockToolUse {
			t.Fatal("stray tool_use persisted in wrap-up message")
		}
	}
	if len(v.Calls) != 2 {
		t.Fatalf("calls = %d, the wrap-up must not execute tools", len(v.Calls))
	}
}

// TestBudgetWrapUpModelFails: a failing wrap-up call still fails the run
// with budget_exhausted and a runtime-built fallback summary.
func TestBudgetWrapUpModelFails(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "x", json.RawMessage(`{}`))},
		{Err: schema.Errorf(schema.CodeInvalidInput, "boom")},
	}})
	e := newEngine(t, testStore(t), fm, tool.NewRegistry())
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: budgetDef(agent.Budget{MaxTurns: 1}), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil || rec.Error.Code != schema.CodeBudgetExhausted ||
		!strings.Contains(rec.Result, "Stopped before finishing: budget exhausted: max_turns 1") ||
		!strings.Contains(rec.Result, "x×1 (1 failed)") {
		t.Fatalf("rec = %+v", rec)
	}
}

// TestBudgetWrapUpToolMarkup: a wrap-up reply that is tool-call markup
// in disguise is discarded in favor of the fallback summary.
func TestBudgetWrapUpToolMarkup(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "x", json.RawMessage(`{}`))},
		{Message: textMsg("<tool_call>\n<function=bash>\n</function>\n</tool_call>")},
	}})
	e := newEngine(t, testStore(t), fm, tool.NewRegistry())
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: budgetDef(agent.Budget{MaxTurns: 1}), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if strings.Contains(rec.Result, "tool_call") || !strings.HasPrefix(rec.Result, "Stopped before finishing") {
		t.Fatalf("result = %q", rec.Result)
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	assertProtocolValid(t, viewMessages(v))
}

// TestWrapUpRunsAfterModel: output guards (agentkit model wrappers) cover
// the wrap-up answer — an edit applies, a failure falls back to the
// runtime summary (the model's text never becomes the result).
func TestWrapUpRunsAfterModel(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("ok", false), nil
	})
	run := func(t *testing.T, mw agentkit.Middleware) store.RunRecord {
		fm := fake.New(fake.Config{Steps: []fake.Step{
			{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
			{Message: textMsg("Status: the secret is hunter2.")},
		}})
		st := testStore(t)
		e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
			Models: map[string]model.Model{"fake": fm}, Tools: regWith(t, echo), Workdir: t.TempDir(), Retry: fastRetry(),
			AgentMiddleware: []agentkit.Middleware{mw}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { e.Close() })
		ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: budgetDef(agent.Budget{MaxTurns: 1}, "echo"), Input: runtime.TextInput("go")})
		if err != nil {
			t.Fatal(err)
		}
		return mustTerminal(t, e, ref.RunID, store.RunFailed)
	}
	reply := func(fn func(msg *schema.Message) error) agentkit.Middleware {
		return agentkit.WrapModelCall("guard", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
			resp, err := next(ctx, r)
			if err != nil || resp == nil || resp.Message == nil {
				return resp, err
			}
			m := *resp.Message
			m.Content = append([]schema.Block(nil), m.Content...)
			if err := fn(&m); err != nil {
				return nil, err
			}
			out := *resp
			out.Message = &m
			return &out, nil
		})
	}
	redact := reply(func(msg *schema.Message) error {
		for i := range msg.Content {
			msg.Content[i].Text = strings.ReplaceAll(msg.Content[i].Text, "hunter2", "***")
		}
		return nil
	})
	if rec := run(t, redact); rec.Result != "Status: the secret is ***." {
		t.Fatalf("redacted wrap-up: %q", rec.Result)
	}
	closed := agentkit.WithFailMode(reply(func(*schema.Message) error { return errors.New("reviewer down") }), agentkit.FailClosed)
	if rec := run(t, closed); strings.Contains(rec.Result, "hunter2") {
		t.Fatalf("fail-closed wrap-up must withhold the reply: %q", rec.Result)
	}
}
