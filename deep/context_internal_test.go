package deep

import (
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/model"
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
