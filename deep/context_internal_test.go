package deep

import (
	"encoding/json"
	"testing"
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
