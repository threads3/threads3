package prebuilt_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func bigTool(name string, size int) tool.Tool {
	return tool.Func(tool.Spec{Name: name, Version: "1", Effect: tool.EffectReadOnly, Description: name},
		func(context.Context, tool.Call) (tool.Result, error) {
			return tool.TextResult(strings.Repeat("line of output\n", size/15), false), nil
		})
}

func reqText(r *model.Request) string {
	raw, _ := json.Marshal(r.Messages)
	return string(raw)
}

func TestContextEditingClearsOldResultsInRequestsOnly(t *testing.T) {
	steps := []fake.Step{}
	for i := range 4 {
		steps = append(steps, calls([3]string{"c" + string(rune('0'+i)), "big", `{}`}))
	}
	steps = append(steps, text("done"))
	m := fake.New(fake.Config{Steps: steps})
	a, _ := agentkit.New(m, agentkit.WithTools(bigTool("big", 4000)), agentkit.WithMiddleware(
		prebuilt.ContextEditing(prebuilt.ContextEditingConfig{Trigger: 1000, Keep: 1})))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	last := reqText(m.Requests()[len(m.Requests())-1])
	if strings.Count(last, "earlier tool output cleared") != 3 {
		t.Fatalf("last request clears: %d", strings.Count(last, "earlier tool output cleared"))
	}
	for _, b := range results(res) {
		if strings.Contains(schema.Text(b.Content), "cleared") {
			t.Fatal("stored thread was edited")
		}
	}
}

func TestTruncateArgsAndUnsupportedContent(t *testing.T) {
	long := strings.Repeat("x", 5000)
	write := tool.Func(tool.Spec{Name: "write_file", Version: "1", Effect: tool.EffectReadOnly, Description: "w"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil })
	steps := []fake.Step{calls([3]string{"w1", "write_file", `{"content":"` + long + `"}`})}
	for range 4 {
		steps = append(steps, calls([3]string{"w" + string(rune('2'+len(steps))), "write_file", `{"content":"small"}`}))
	}
	steps = append(steps, text("done"))
	m := fake.New(fake.Config{Steps: steps, Capabilities: model.Capabilities{MaxContext: 100000}})
	user := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "see"},
		{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("png")}}}
	a, _ := agentkit.New(m, agentkit.WithTools(write), agentkit.WithMiddleware(
		prebuilt.TruncateArgs(prebuilt.TruncateArgsConfig{Trigger: 100, Keep: 2, MaxChars: 50}), prebuilt.UnsupportedContent()))
	res, err := a.Invoke(ctx, "", agentkit.UserMessages(user))
	if err != nil {
		t.Fatal(err)
	}
	last := reqText(m.Requests()[len(m.Requests())-1])
	if strings.Contains(last, long) || !strings.Contains(last, "truncated to save context") || !strings.Contains(last, "image omitted") {
		t.Fatalf("request not edited: truncated=%v image=%v", !strings.Contains(last, long), strings.Contains(last, "image omitted"))
	}
	raw, _ := json.Marshal(res.Messages)
	if !strings.Contains(string(raw), long) {
		t.Fatal("stored thread was edited")
	}
}

func TestPromptCachingOption(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("hi")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(prebuilt.PromptCaching("1h")))
	if _, err := a.Run(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if string(m.Requests()[0].Options["anthropic.cache"]) != `"1h"` {
		t.Fatalf("options = %v", m.Requests()[0].Options)
	}
}

// Summaries fold old messages in requests, are kept for later calls (no
// second summary while the folded request fits) and leave the thread
// intact.
func TestSummarizationFoldsRequestsOnly(t *testing.T) {
	summarizer := fake.New(fake.Config{Steps: []fake.Step{text("SUMMARY-1"), text("SUMMARY-2")}})
	m := fake.New(fake.Config{Steps: []fake.Step{text("a1"), text("a2"), text("a3"), text("a4")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(prebuilt.Summarization(prebuilt.SummarizationConfig{
		Model: summarizer, Trigger: 600, KeepMessages: 2, KeepFraction: 0.01})))
	big := strings.Repeat("long question text ", 80) // ~ 400 tokens each
	for i, q := range []string{big, big, "short", "short"} {
		if _, err := a.Invoke(ctx, "t", agentkit.Prompt(q)); err != nil {
			t.Fatalf("turn %d: %v", i, err)
		}
	}
	if len(summarizer.Requests()) != 1 {
		t.Fatalf("summaries written: %d", len(summarizer.Requests()))
	}
	last := reqText(m.Requests()[3])
	if !strings.Contains(last, "SUMMARY-1") || strings.Count(last, "long question text") > 80 {
		t.Fatalf("last request not folded: %.300s", last)
	}
	snap, _ := a.State(ctx, "t")
	if n := len(agentkit.Messages.Get(snap.State)); n != 8 {
		t.Fatalf("stored thread has %d messages, want all 8", n)
	}
}

func TestSummarizationOnContextOverflow(t *testing.T) {
	summarizer := fake.New(fake.Config{Steps: []fake.Step{text("S")}})
	overflow := fake.Step{Err: schema.Errorf(schema.CodeContextOverflow, "too long")}
	m := fake.New(fake.Config{Steps: []fake.Step{text("a1"), text("a2"), overflow, text("after summary")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(prebuilt.Summarization(prebuilt.SummarizationConfig{Model: summarizer, Trigger: 1 << 30, KeepMessages: 1})))
	for _, q := range []string{"one", "two"} {
		if _, err := a.Invoke(ctx, "t", agentkit.Prompt(q)); err != nil {
			t.Fatal(err)
		}
	}
	got, err := a.Invoke(ctx, "t", agentkit.Prompt("three"))
	if err != nil || got.Text() != "after summary" || len(summarizer.Requests()) != 1 {
		t.Fatalf("%v %q summaries=%d", err, got.Text(), len(summarizer.Requests()))
	}
}

func TestContextMiddlewareContracts(t *testing.T) {
	for _, mw := range []agentkit.Middleware{
		prebuilt.ContextEditing(prebuilt.ContextEditingConfig{Trigger: 10, Keep: 1}),
		prebuilt.TruncateArgs(prebuilt.TruncateArgsConfig{Trigger: 10, Keep: 1, MaxChars: 5}),
		prebuilt.UnsupportedContent(),
		prebuilt.PromptCaching("5m"),
	} {
		t.Run(mw.Name(), func(t *testing.T) { mwtest.Check(t, mw) })
	}
}

// One user input followed by a long tool loop (a deep agent's usual run):
// the summary may cut between turns, never only at user inputs, or the
// request could never shrink.
func TestSummarizationInsideOneLongTask(t *testing.T) {
	summarizer := fake.New(fake.Config{Steps: []fake.Step{text("SUMMARY-1"), text("SUMMARY-2"), text("SUMMARY-3")}})
	var steps []fake.Step
	for i := range 8 {
		steps = append(steps, calls([3]string{"c" + string(rune('a'+i)), "big", `{}`}))
	}
	steps = append(steps, text("done"))
	m := fake.New(fake.Config{Steps: steps})
	a, _ := agentkit.New(m, agentkit.WithTools(bigTool("big", 1500)), agentkit.WithMiddleware(prebuilt.Summarization(prebuilt.SummarizationConfig{
		Model: summarizer, Trigger: 1200, KeepMessages: 2, KeepFraction: 0.01})))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("do the long task"))
	if err != nil || res.Text() != "done" {
		t.Fatalf("%v %q", err, res.Text())
	}
	if len(summarizer.Requests()) == 0 {
		t.Fatal("never summarized inside the task")
	}
	last := m.Requests()[len(m.Requests())-1]
	if !strings.Contains(reqText(last), "SUMMARY-") || strings.Count(reqText(last), "line of output") > 300 {
		t.Fatalf("last request not folded: %d bytes", len(reqText(last)))
	}
	// the folded request keeps every tool call with its result
	for i, msg := range last.Messages {
		for _, b := range msg.Content {
			if b.Type == schema.BlockToolResult && (i == 0 || !strings.Contains(reqText(&model.Request{Messages: last.Messages[i-1 : i]}), b.ToolCallID)) {
				t.Fatalf("tool result %s without its call", b.ToolCallID)
			}
		}
	}
}
