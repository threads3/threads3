package prebuilt_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/mwtest"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func TestCostBudgetSoftFallbackAndHardWrapUp(t *testing.T) {
	ctx := context.Background()
	ping := tool.NoArgs("ping", "ping", func(context.Context) (string, error) { return "ok", nil })

	// Expensive primary: $10/1M input -> 100k input tokens = $1.00.
	primary := fake.New(fake.Config{
		Info: model.Info{Provider: "openai", Model: "expensive"},
		Steps: []fake.Step{
			{Message: &schema.Message{
				ID: "m1", Role: schema.RoleAssistant, Model: "expensive", StopReason: schema.StopToolUse,
				Usage:   &schema.Usage{InputTokens: 85_000, OutputTokens: 0, Known: true}, // $0.85 (>= 0.80 soft threshold)
				Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "ping", Input: json.RawMessage(`{}`)}},
			}},
		},
	})
	// Cheap fallback: $1/1M input -> 200k input tokens = $0.20 -> total $1.05 (>= $1.00 hard cap).
	cheap := fake.New(fake.Config{
		Info: model.Info{Provider: "openai", Model: "cheap"},
		Steps: []fake.Step{
			{Message: &schema.Message{
				ID: "m2", Role: schema.RoleAssistant, Model: "cheap", StopReason: schema.StopToolUse,
				Usage:   &schema.Usage{InputTokens: 200_000, OutputTokens: 0, Known: true}, // +$0.20 -> $1.05
				Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: "ping", Input: json.RawMessage(`{}`)}},
			}},
			{Message: &schema.Message{
				ID: "m3", Role: schema.RoleAssistant, Model: "cheap", StopReason: schema.StopEndTurn,
				Usage:   &schema.Usage{InputTokens: 1_000, OutputTokens: 100, Known: true},
				Content: []schema.Block{{Type: schema.BlockText, Text: "wrapped up"}},
			}},
		},
	})

	prices := model.PriceTable{
		"openai:expensive": {InputPerMTok: 10, OutputPerMTok: 10},
		"openai:cheap":     {InputPerMTok: 1, OutputPerMTok: 1},
	}
	mw := prebuilt.CostBudget(prebuilt.CostBudgetConfig{
		MaxCostUSD:    1.00,
		SoftFraction:  0.8,
		FallbackModel: cheap,
		Pricing:       prices,
	})
	mwtest.Check(t, mw)

	a, err := agentkit.New(primary, agentkit.WithTools(ping), agentkit.WithMiddleware(mw))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Chat(ctx, "t-cost", "start")
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "wrapped up" {
		t.Fatalf("text=%q want wrapped up", res.Text())
	}
	if len(primary.Requests()) != 1 {
		t.Fatalf("primary called %d times, want 1", len(primary.Requests()))
	}
	if len(cheap.Requests()) != 2 {
		t.Fatalf("cheap called %d times, want 2 (1 soft fallback + 1 hard wrap-up)", len(cheap.Requests()))
	}
	// Hard wrap-up call must strip tools.
	if len(cheap.Requests()[1].Tools) != 0 {
		t.Fatalf("wrap-up call still offered tools: %+v", cheap.Requests()[1].Tools)
	}
}
