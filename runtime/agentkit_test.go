package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func akText(s string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func akCalls(cs ...[3]string) fake.Step {
	m := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse}
	for _, c := range cs {
		m.Content = append(m.Content, schema.Block{Type: schema.BlockToolUse, ToolCallID: c[0], ToolName: c[1], Input: json.RawMessage(c[2])})
	}
	return fake.Step{Message: m}
}

func akEcho(runs *atomic.Int32, effect tool.Effect) tool.Tool {
	return tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: effect, Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			runs.Add(1)
			return tool.TextResult("echo "+string(c.Input), false), nil
		})
}

func adapted(t *testing.T, m *fake.Model, mws []runtime.Middleware, opts ...agentkit.Option) *agentkit.Agent {
	t.Helper()
	a, err := agentkit.New(m, append(opts, agentkit.WithMiddleware(runtime.AsAgentkit(mws, runtime.AgentkitOptions{Scope: "s1"})))...)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func toolResult(r *agentkit.Result, callID string) schema.Block {
	for _, m := range r.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && b.ToolCallID == callID {
				return b
			}
		}
	}
	return schema.Block{}
}

func blockText(b schema.Block) string { return agentkit.TextOf(schema.Message{Content: b.Content}) }

func TestAgentkitPromptAndDurableStateLimit(t *testing.T) {
	ctx := context.Background()
	m := fake.New(fake.Config{Steps: []fake.Step{akText("one"), akText("two")}})
	a := adapted(t, m, []runtime.Middleware{
		runtime.Bundle("guide", runtime.WithPrompt("PROMPT-SECTION")),
		middleware.ModelLimit{PerTask: 2, Message: "limit hit"}, // reduced state key + Finish
	}, agentkit.WithSystemPrompt("base"))
	for _, q := range []string{"a", "b"} {
		if _, err := a.Invoke(ctx, "t", agentkit.Prompt(q)); err != nil {
			t.Fatal(err)
		}
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("c"))
	if err != nil || !strings.Contains(res.Text(), "limit hit") || len(m.Requests()) != 2 {
		t.Fatalf("%q %v requests=%d", res.Text(), err, len(m.Requests()))
	}
	if sys := m.Requests()[0].System; !strings.Contains(sys, "base") || !strings.Contains(sys, "PROMPT-SECTION") {
		t.Fatalf("system = %q", sys)
	}
}

func TestAgentkitCallToolsAndRetry(t *testing.T) {
	ctx := context.Background()
	var runs atomic.Int32
	planner := runtime.BeforeModel("planner", func(_ context.Context, c *runtime.ModelCall) error {
		if c.Turn == 1 {
			c.CallTools("planner", runtime.PlannedCall{Name: "echo", Input: json.RawMessage(`{"q":"seed"}`)})
		}
		return nil
	})
	critic := runtime.AfterModel("critic", func(_ context.Context, c *runtime.ModelCall, msg *schema.Message) error {
		if agentkit.TextOf(*msg) == "bad" {
			c.Retry("critic", "be concise")
		}
		return nil
	})
	m := fake.New(fake.Config{Steps: []fake.Step{akText("bad"), akText("good")}})
	a := adapted(t, m, []runtime.Middleware{planner, critic}, agentkit.WithTools(akEcho(&runs, tool.EffectReadOnly)))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil || res.Text() != "good" || runs.Load() != 1 {
		t.Fatalf("%q %v runs=%d", res.Text(), err, runs.Load())
	}
	reqs := m.Requests()
	if len(reqs) != 2 {
		t.Fatalf("model calls = %d", len(reqs))
	}
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	if agentkit.TextOf(last) != "be concise" {
		t.Fatalf("retry feedback missing: %q", agentkit.TextOf(last))
	}
	// the rejected reply is never stored
	for _, msg := range res.Messages {
		if agentkit.TextOf(msg) == "bad" {
			t.Fatal("the rejected reply was persisted")
		}
	}
}

func TestAgentkitToolGuardsAndLimits(t *testing.T) {
	ctx := context.Background()
	var runs atomic.Int32
	guard := runtime.BeforeToolCall("guard", func(_ context.Context, c *runtime.ToolCall) hooks.PreOutcome {
		if strings.Contains(string(c.Input), "ask") {
			return hooks.PreOutcome{Decision: hooks.DecAsk, Reason: "sensitive"}
		}
		if strings.Contains(string(c.Input), "deny") {
			return hooks.PreOutcome{Decision: hooks.DecDeny, Reason: "forbidden"}
		}
		return hooks.PreOutcome{}
	})
	redact := runtime.AfterToolCall("redact", func(_ context.Context, c *runtime.ToolCall, text string, isErr bool) hooks.PostOutcome {
		out := strings.ReplaceAll(text, "secret", "[redacted]")
		return hooks.PostOutcome{Text: &out}
	})
	tag := runtime.PrepareToolCall("tag", func(_ context.Context, c *runtime.ToolCall) (json.RawMessage, error) {
		var in map[string]any
		json.Unmarshal(c.Input, &in)
		in["tagged"] = true
		return json.Marshal(in)
	})
	m := fake.New(fake.Config{Steps: []fake.Step{
		akCalls([3]string{"c1", "echo", `{"q":"secret"}`}, [3]string{"c2", "echo", `{"q":"deny"}`}, [3]string{"c3", "echo", `{"q":"ask"}`},
			[3]string{"c4", "echo", `{"q":"over"}`}),
		akText("done"),
	}})
	a := adapted(t, m, []runtime.Middleware{guard, redact, tag, middleware.ToolLimit{PerRun: map[string]int{"echo": 3}}},
		agentkit.WithTools(akEcho(&runs, tool.EffectReadOnly)))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || !res.Interrupted() {
		t.Fatalf("%+v %v", res.Interrupts, err)
	}
	reqs := agentkit.Requests(res)
	if len(reqs) != 1 {
		t.Fatalf("requests = %v", reqs)
	}
	for _, r := range reqs {
		if r.Tool != "echo" || r.Description != "sensitive" {
			t.Fatalf("request = %+v", r)
		}
	}
	res, err = a.Invoke(ctx, "t", agentkit.ApproveAll(res))
	if err != nil || res.Text() != "done" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	if got := blockText(toolResult(res, "c1")); !strings.Contains(got, "[redacted]") || !strings.Contains(got, "tagged") {
		t.Fatalf("c1 = %q (redaction or prepare_tool_call missing)", got)
	}
	if r := toolResult(res, "c2"); !r.IsError || !strings.Contains(blockText(r), "forbidden") {
		t.Fatalf("c2 = %+v", r)
	}
	if r := toolResult(res, "c4"); !r.IsError || !strings.Contains(blockText(r), "limit reached") {
		t.Fatalf("c4 = %q (ToolLimit: 4th call of a 3-per-run limit)", blockText(r))
	}
	if runs.Load() != 2 { // c1 and the approved c3; c2 denied, c4 limited
		t.Fatalf("runs = %d", runs.Load())
	}
}

func TestAgentkitPermissionsAndFailClosed(t *testing.T) {
	ctx := context.Background()
	finisher := runtime.BeforeModel("finisher", func(_ context.Context, c *runtime.ModelCall) error {
		c.Finish("finisher", "short-circuit")
		return nil
	})
	// without finish_run the Finish is refused and the model answers
	m := fake.New(fake.Config{Steps: []fake.Step{akText("model answer")}})
	a := adapted(t, m, runtime.Grant(runtime.Permissions{}, finisher))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("x"))
	if err != nil || res.Text() != "model answer" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	// granted: no model call at all
	m2 := fake.New(fake.Config{})
	b := adapted(t, m2, []runtime.Middleware{finisher})
	if res, err := b.Invoke(ctx, "", agentkit.Prompt("x")); err != nil || res.Text() != "short-circuit" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	broken := runtime.BeforeModel("broken", func(context.Context, *runtime.ModelCall) error { return errors.New("boom") },
		runtime.WithFailMode(runtime.FailClosed))
	c := adapted(t, fake.New(fake.Config{Steps: []fake.Step{akText("never")}}), []runtime.Middleware{broken})
	if _, err := c.Invoke(ctx, "", agentkit.Prompt("x")); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("fail-closed hook did not fail the run: %v", err)
	}
	open := runtime.BeforeModel("open", func(context.Context, *runtime.ModelCall) error { return errors.New("boom") })
	d := adapted(t, fake.New(fake.Config{Steps: []fake.Step{akText("fine")}}), []runtime.Middleware{open})
	if res, err := d.Invoke(ctx, "", agentkit.Prompt("x")); err != nil || res.Text() != "fine" {
		t.Fatalf("fail-open hook: %q %v", res.Text(), err)
	}
}

func TestAgentkitHistoryEdit(t *testing.T) {
	ctx := context.Background()
	folder := runtime.BeforeModel("folder", func(_ context.Context, c *runtime.ModelCall) error {
		h := c.History()
		if len(h) >= 3 && !strings.HasPrefix(agentkit.TextOf(h[0].Message), "SUMMARY") {
			c.ProposeHistoryEdit("folder", runtime.HistoryEdit{ThroughSeq: h[len(h)-2].Seq, Summary: "SUMMARY of earlier turns"})
		}
		return nil
	})
	m := fake.New(fake.Config{Steps: []fake.Step{akText("a1"), akText("a2")}})
	a := adapted(t, m, []runtime.Middleware{folder})
	a.Invoke(ctx, "t", agentkit.Prompt("q1"))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("q2"))
	if err != nil || res.Text() != "a2" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	if len(res.Messages) != 3 || !strings.HasPrefix(agentkit.TextOf(res.Messages[0]), "SUMMARY") {
		t.Fatalf("history not folded durably: %d messages", len(res.Messages))
	}
	req := m.Requests()[1]
	if len(req.Messages) != 2 || !strings.HasPrefix(agentkit.TextOf(req.Messages[0]), "SUMMARY") {
		t.Fatalf("request not prepared on the folded history: %d messages", len(req.Messages))
	}
}
