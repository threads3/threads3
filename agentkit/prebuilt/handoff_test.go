package prebuilt_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/tool"
)

// A transfer moves the conversation: the next model call (and the next
// user turn) is served by the target's model and tools; the host cannot
// call the target's tools.
func TestHandoffsMoveTheConversation(t *testing.T) {
	var refunds int
	refund := tool.Func(tool.Spec{Name: "refund", Version: "1", Effect: tool.EffectExternalWrite, Description: "refund"},
		func(context.Context, tool.Call) (tool.Result, error) {
			refunds++
			return tool.TextResult("refunded", false), nil
		})
	host := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"r0", "refund", `{}`}),
		calls([3]string{"h", "transfer_to_agent", `{"agent":"billing","message":"wants a refund"}`}),
	}})
	billing := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"r1", "refund", `{}`}), text("refund done"), text("still billing"),
	}})
	a, err := agentkit.New(host, agentkit.WithMiddleware(prebuilt.Handoffs("front",
		prebuilt.HandoffAgent{Name: "billing", Description: "refunds", SystemPrompt: "You are billing.", Model: billing, Tools: []tool.Tool{refund}})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("I want my money back"))
	if err != nil || res.Text() != "refund done" || refunds != 1 {
		t.Fatalf("%v %q refunds=%d", err, res.Text(), refunds)
	}
	if got := prebuilt.ActiveAgent(res.State); got != "billing" {
		t.Fatalf("active = %q", got)
	}
	if sys := billing.Requests()[0].System; !strings.HasPrefix(sys, "You are billing.") {
		t.Fatalf("billing's prompt not in effect: %q", sys)
	}
	for _, td := range host.Requests()[0].Tools {
		if td.Name == "refund" {
			t.Fatal("the host was offered billing's tool")
		}
	}
	if res, err = a.Invoke(ctx, "t", agentkit.Prompt("thanks")); err != nil || res.Text() != "still billing" {
		t.Fatalf("next turn: %v %q", err, res.Text())
	}
}

func TestHandoffsContract(t *testing.T) {
	mwtest.Check(t, prebuilt.Handoffs("front", prebuilt.HandoffAgent{Name: "billing", SystemPrompt: "b"}))
}
