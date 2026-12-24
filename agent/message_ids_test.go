package agent_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func TestRepeatedProviderIDPreservesToolHistory(t *testing.T) {
	const shared = "provider-reply"
	ctx := t.Context()
	steps := []fake.Step{callStep("one", "inspect", "{}"), callStep("two", "inspect", "{}"), textStep("done"), textStep("later")}
	for i := range steps {
		steps[i].Message.ID = shared
	}
	fm := fake.New(fake.Config{Steps: steps})
	inspect := tool.Func(tool.Spec{Name: "inspect", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("checked", false), nil })
	a, err := agent.New(agent.Config{Model: fm, RequestLog: true, Tools: []tool.Tool{inspect}})
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.Invoke(ctx, "report", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	requests := fm.Requests()
	if len(requests) != 3 {
		t.Fatalf("model calls=%d", len(requests))
	}
	var pairs []string
	for _, m := range requests[2].Messages {
		for _, b := range m.Content {
			if b.ToolCallID != "" {
				pairs = append(pairs, string(b.Type)+"/"+b.ToolCallID)
			}
		}
	}
	want := []string{"tool_use/one", "tool_result/one", "tool_use/two", "tool_result/two"}
	if !reflect.DeepEqual(pairs, want) {
		t.Fatalf("third model request lost a tool pair: %v", pairs)
	}
	if len(first.Messages) != 6 || first.Messages[1].ID != shared || first.Messages[5].ID == shared {
		t.Fatalf("expected only later collisions to get local IDs: %+v", first.Messages)
	}
	second, err := a.Invoke(ctx, first.Thread, agent.Prompt("continue"))
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Messages) != 8 || messageText(&second.Messages[5]) != "done" || messageText(&second.Messages[7]) != "later" {
		t.Fatalf("history changed across input boundary: %+v", second.Messages)
	}
	seen := map[string]bool{}
	for _, m := range second.Messages {
		if m.ID == "" || seen[m.ID] {
			t.Fatalf("duplicate message ID %q", m.ID)
		}
		seen[m.ID] = true
	}
	replay, err := a.Continue(ctx, first.Thread)
	if err != nil || !reflect.DeepEqual(replay.Messages, second.Messages) || len(fm.Requests()) != 4 {
		t.Fatalf("unstable IDs after replay: %v", err)
	}
	entries, err := a.Entries(ctx, first.Thread)
	if err != nil {
		t.Fatal(err)
	}
	var recorded int
	for _, e := range entries {
		if e.Type == "agent.model_exchange" {
			var ex agent.ModelExchange
			if err := json.Unmarshal(e.Data, &ex); err != nil || ex.Response == nil || ex.Response.ID != shared {
				t.Fatalf("request log must preserve the provider's response ID: %v", err)
			}
			recorded++
		}
	}
	if recorded != 4 {
		t.Fatalf("recorded %d exchanges", recorded)
	}
}

func TestProviderIDCannotReplaceUserInput(t *testing.T) {
	input := agent.Prompt("original user input")
	input.Messages[0].ID = "same"
	step := textStep("different answer")
	step.Message.ID = "same"
	a, err := agent.New(agent.Config{Model: fake.New(fake.Config{Steps: []fake.Step{step}})})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(t.Context(), "one", input)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 2 || res.Messages[0].Role != schema.RoleUser ||
		res.Messages[0].ID != "same" || res.Messages[1].ID == "same" {
		t.Fatalf("provider replaced user input: %+v", res.Messages)
	}
}
