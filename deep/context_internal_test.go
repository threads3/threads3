package deep

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/router"
	"github.com/threads3/threads3/schema"
)

func TestSummaryOutcomeDecodesLegacyStringResult(t *testing.T) {
	var out summaryOutcome
	if err := json.Unmarshal([]byte(`"legacy summary"`), &out); err != nil {
		t.Fatal(err)
	}
	if out.Text != "legacy summary" {
		t.Fatalf("text %q", out.Text)
	}
}

func TestContextLimitDoesNotReserveTheoreticalMaxOutput(t *testing.T) {
	m := model.FromFunc(model.Info{Provider: "test", Model: "test"}, model.Capabilities{MaxContext: 128000, MaxOutput: 128000}, nil)
	if got := contextLimit(m, 0, SummarizationConfig{TriggerFraction: 0.85}); got != 102400 {
		t.Fatalf("implicit output limit = %d, want 102400", got)
	}
	if got := contextLimit(m, 64000, SummarizationConfig{TriggerFraction: 0.85}); got != 38400 {
		t.Fatalf("explicit output limit = %d, want 38400", got)
	}
}

func TestSummarizeKeepsRoutedProvider(t *testing.T) {
	concrete := model.FromFunc(model.Info{Provider: "concrete", Model: "small"}, model.Capabilities{MaxContext: 1000}, func(context.Context, *model.Request) (*schema.Message, error) {
		return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "summary"}}}, nil
	})
	virtual := router.NewVirtual(model.Info{Provider: "auto", Model: "cheap"}, model.Capabilities{}, router.Func(func(context.Context, *model.Request) (model.Model, error) {
		return concrete, nil
	}))
	out, err := summarize(t.Context(), virtual, &model.Request{})
	if err != nil {
		t.Fatal(err)
	}
	if out.Provider != "concrete" || out.Model != "small" {
		t.Fatalf("routed summarizer identity = %q/%q", out.Provider, out.Model)
	}
}
