package multi_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/multi"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func TestSwarmStickyHandoffAcrossTurns(t *testing.T) {
	ctx := context.Background()
	refund := tool.NoArgs("issue_refund", "Issue a refund", func(context.Context) (string, error) {
		return "refund-ok", nil
	})

	triageModel := fake.Script(
		fake.Call(prebuilt.HandoffTool, map[string]any{"agent": "billing", "message": "refund request"}),
	)
	billingModel := fake.Script(
		fake.Call("issue_refund", nil),
		fake.Reply("Refund issued."),
		fake.Reply("Your refund ID is #99."),
	)

	swarm, err := multi.NewSwarm(
		multi.SwarmMember{Name: "triage", SystemPrompt: "Route users.", Model: triageModel},
		[]multi.SwarmMember{
			{Name: "billing", Description: "Handles refunds", SystemPrompt: "Process billing.", Model: billingModel, Tools: []tool.Tool{refund}},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	th := swarm.Thread("swarm-1")
	res1, err := th.Chat(ctx, "Please refund my order")
	if err != nil || res1.Text() != "Refund issued." {
		t.Fatalf("turn 1: err=%v text=%q", err, res1.Text())
	}
	// Sticky handoff: turn 2 goes directly to billing without re-calling triage!
	res2, err := th.Chat(ctx, "What is the refund ID?")
	if err != nil || res2.Text() != "Your refund ID is #99." {
		t.Fatalf("turn 2: err=%v text=%q", err, res2.Text())
	}
	if len(triageModel.Requests()) != 1 {
		t.Fatalf("triage called %d times, want 1 (sticky handoff)", len(triageModel.Requests()))
	}
}

func TestParallelEnsembleSynthesizesCandidates(t *testing.T) {
	ctx := context.Background()
	a1, _ := agentkit.New(fake.Script(fake.Reply("Use token bucket.")), agentkit.WithName("architect"))
	a2, _ := agentkit.New(fake.Script(fake.Reply("Use sliding window with Redis.")), agentkit.WithName("sre"))
	synthModel := fake.Script(fake.Reply("Consensus: combine token bucket with Redis backing."))
	synth, _ := agentkit.New(synthModel, agentkit.WithName("judge"))

	res, err := multi.ParallelEnsemble(ctx, "Design a rate limiter", []multi.EnsembleMember{
		{Name: "architect", Agent: a1},
		{Name: "sre", Agent: a2},
	}, synth)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Members) != 2 || !strings.Contains(res.Answer, "Consensus:") {
		t.Fatalf("ensemble result: %+v", res)
	}
	// Synthesizer saw both candidate outputs.
	lastMsg := synthModel.Requests()[0].Messages[0].Content[0].Text
	if !strings.Contains(lastMsg, "Use token bucket.") || !strings.Contains(lastMsg, "sliding window") {
		t.Fatalf("synthesizer did not receive both candidates:\n%s", lastMsg)
	}
}
