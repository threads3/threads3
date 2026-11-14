package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

// Design 22 F4: a handoff ends the run and the target agent answers on
// the same task with the conversation so far.
func TestHandoff(t *testing.T) {
	rm := &routingModel{fn: func(req *model.Request) model.Stream {
		switch {
		case strings.Contains(req.System, "front desk"):
			for _, m := range req.Messages {
				for _, b := range m.Content {
					if b.ToolCallID == "h1" && b.Type == "tool_result" {
						return text("should not get here")
					}
				}
			}
			if lastUserText(req) == "go" {
				return &oneShot{msg: toolMsg("h1", "handoff", json.RawMessage(`{"agent":"billing","message":"refund question"}`))}
			}
			return &oneShot{msg: toolMsg("h2", "handoff", json.RawMessage(`{"agent":"stranger"}`))}
		case strings.Contains(req.System, "billing desk"):
			if !strings.Contains(lastUserText(req), "refund question") {
				return text("missing note")
			}
			return text("billing answer")
		}
		return text("?")
	}}
	billing := agent.Definition{Name: "billing", Instructions: "billing desk", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}}
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": rm},
		Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		SubAgents: map[string]agent.Definition{"billing": billing},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	front := agent.Definition{Name: "front", Instructions: "front desk", Model: "fake", Handoffs: []string{"billing"}, Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ctx := context.Background()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: front, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if rec.Result != "Handed off to billing" {
		t.Fatalf("source result %q", rec.Result)
	}
	var next store.RunRecord
	waitFor(t, "billing run", func() bool {
		runs, _ := e.RunsOfTask(ctx, ref.TaskID)
		for _, r := range runs {
			if r.ID != ref.RunID && store.TerminalRun(r.Status) {
				next = r
				return true
			}
		}
		return false
	})
	if next.Definition.Name != "billing" || next.Result != "billing answer" {
		t.Fatalf("next run: %s %q", next.Definition.Name, next.Result)
	}
	// an agent outside the allowlist is refused (the tool errors, no handoff)
	ref2, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: front, Input: runtime.TextInput("again")})
	waitFor(t, "second run", func() bool {
		v, _ := e.Get(ctx, ref2.RunID)
		return len(v.Calls) > 0 && v.Calls[0].Result != nil
	})
	v, _ := e.Get(ctx, ref2.RunID)
	if !v.Calls[0].Result.IsError || !strings.Contains(v.Calls[0].Result.Content[0].Text, "cannot hand off") {
		t.Fatalf("refusal: %+v", v.Calls[0].Result)
	}
	_ = e.Cancel(ctx, ref2.RunID)
}
