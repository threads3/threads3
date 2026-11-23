package evals_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/evals"
	"github.com/threads3/threads3/agentkit/trajectory"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func TestEvalRunnerPassKGradersAndJudge(t *testing.T) {
	ctx := context.Background()
	lookup := tool.ReadOnly("lookup", "lookup", func(_ context.Context, in struct {
		ID string `json:"id"`
	}) (string, error) {
		return "order-" + in.ID + ":paid", nil
	})

	// Model answers deterministically based on prompt.
	agentModel := model.FromFunc(model.Info{Provider: "openai", Model: "gpt-5-mini"}, model.Capabilities{Tools: true},
		func(_ context.Context, req *model.Request) (*schema.Message, error) {
			u := &schema.Usage{InputTokens: 1000, OutputTokens: 200, Known: true}
			for _, m := range req.Messages {
				for _, b := range m.Content {
					if b.Type == schema.BlockToolResult {
						return &schema.Message{ID: "a2", Role: schema.RoleAssistant, Model: "gpt-5-mini", StopReason: schema.StopEndTurn, Usage: u,
							Content: []schema.Block{{Type: schema.BlockText, Text: `{"status":"paid"}`}}}, nil
					}
				}
			}
			last := agentkit.TextOf(req.Messages[len(req.Messages)-1])
			if strings.Contains(last, "order") {
				return &schema.Message{ID: "a1", Role: schema.RoleAssistant, Model: "gpt-5-mini", StopReason: schema.StopToolUse, Usage: u,
					Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: []byte(`{"id":"42"}`)}}}, nil
			}
			return &schema.Message{ID: "a0", Role: schema.RoleAssistant, Model: "gpt-5-mini", StopReason: schema.StopEndTurn, Usage: u,
				Content: []schema.Block{{Type: schema.BlockText, Text: "Hello, world!"}}}, nil
		})
	a, err := agentkit.New(agentModel, agentkit.WithTools(lookup))
	if err != nil {
		t.Fatal(err)
	}

	judge := fake.New(fake.Config{Steps: []fake.Step{
		fake.Reply(`{"pass":true,"score":1.0,"reason":"accurate"}`),
		fake.Reply(`{"pass":true,"score":0.95,"reason":"valid json"}`),
		fake.Reply(`{"pass":true,"score":1.0,"reason":"accurate"}`),
		fake.Reply(`{"pass":true,"score":0.95,"reason":"valid json"}`),
	}})

	rep := evals.Runner{
		Agent:       a,
		PassK:       2,
		Concurrency: 1,
		ModelInfo:   model.Info{Provider: "openai", Model: "gpt-5-mini"},
		Graders: []evals.Grader{
			evals.Contains(""),
			evals.NotContains("ERROR"),
			evals.Trajectory(trajectory.Subset),
			evals.LLMJudge(judge, "Answer is accurate and helpful."),
		},
	}.Run(ctx, []evals.Case{
		{ID: "greet", Prompt: "say hello", Expected: "Hello"},
		{ID: "order", Prompt: "check order 42", Expected: "paid", ExpectedTrajectory: []trajectory.Call{{Name: "lookup"}}},
	})

	if rep.TotalCases != 2 || rep.PassedCases != 2 || rep.PassAtK != 1.0 {
		t.Fatalf("report failed: %+v\n%s", rep, rep.FormatTable())
	}
	if rep.TotalCostUSD <= 0 {
		t.Fatalf("expected non-zero estimated cost, got %v", rep.TotalCostUSD)
	}
	if tbl := rep.FormatTable(); !strings.Contains(tbl, "greet") || !strings.Contains(tbl, "TOTAL: 2/2") {
		t.Fatalf("unexpected table:\n%s", tbl)
	}
}

func TestLLMJudgeFailsClosedOnUnparseableOutput(t *testing.T) {
	badJudge := fake.Script(fake.Reply("not json at all"))
	sc := evals.LLMJudge(badJudge, "must be accurate").Grade(context.Background(), evals.Case{Prompt: "hi"}, &agentkit.Result{})
	if sc.Pass {
		t.Fatalf("broken judge must fail closed: %+v", sc)
	}
	if !evals.JSONValid().Grade(context.Background(), evals.Case{}, &agentkit.Result{
		Messages: []schema.Message{{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "```json\n{\"ok\":true}\n```"}}}},
	}).Pass {
		t.Fatal("JSONValid failed on fenced JSON")
	}
}
