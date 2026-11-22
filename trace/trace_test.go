package trace

import (
	"testing"
	"time"

	"github.com/threads3/threads3/i18n"
	"github.com/threads3/threads3/i18n/zh"
)

func TestOffsetsAreClampedAndRelative(t *testing.T) {
	origin := time.Date(2026, 10, 24, 8, 0, 0, 0, time.UTC)
	b := &builder{origin: origin}
	if got := b.off(origin.Add(1500 * time.Millisecond)); got != 1500 {
		t.Fatalf("off = %d", got)
	}
	if got := b.off(origin.Add(-time.Second)); got != 0 {
		t.Fatalf("an event before the run started must clamp to 0, got %d", got)
	}
}

func TestWalkVisitsNestedSpans(t *testing.T) {
	spans := []Span{{ID: "a", Kind: "tool", Children: []Span{{ID: "b", Kind: "child", Children: []Span{{ID: "c", Kind: "model"}}}}}, {ID: "d", Kind: "model"}}
	var ids []string
	walk(spans, func(s Span) { ids = append(ids, s.ID) })
	if len(ids) != 4 || ids[0] != "a" || ids[2] != "c" || ids[3] != "d" {
		t.Fatalf("walk order: %v", ids)
	}
}

func TestIsTerminal(t *testing.T) {
	for status, want := range map[string]bool{"succeeded": true, "failed": true, "cancelled": true, "running": false, "waiting": false, "queued": false} {
		if isTerminal(status) != want {
			t.Errorf("isTerminal(%q) != %v", status, want)
		}
	}
}

func TestCleanRuleNameMapsAutoIDsToRuleLabels(t *testing.T) {
	byID := map[string]string{"r_fglkrq": "规则 1", "r_custom": "禁止内网"}
	if got := cleanRuleName("r_fglkrq", byID); got != "规则 1" {
		t.Fatalf("got %q", got)
	}
	if got := cleanRuleName("r_custom", byID); got != "禁止内网" {
		t.Fatalf("got %q", got)
	}
	if got := cleanRuleName("r_abcdef", nil); got != "rule 1" {
		t.Fatalf("got %q", got)
	}
	if got := cleanRuleName("明文规则名", nil); got != "明文规则名" {
		t.Fatalf("got %q", got)
	}
}

// Span names are English formats; a host's catalog localizes them.
func TestSpanNamesAreLocalized(t *testing.T) {
	if got := label(hookNodeLabels, "before_model"); got != "Before model call" {
		t.Fatalf("English: %q", got)
	}
	i18n.SetDefault(zh.Catalog)
	defer i18n.SetDefault(nil)
	if got := label(hookNodeLabels, "before_model") + " · " + label(mwLabels, "tool_limit"); got != "调用模型前 · 工具调用上限" {
		t.Fatalf("Chinese: %q", got)
	}
	if got := cleanRuleName("r_abcdef", nil); got != "规则 1" {
		t.Fatalf("Chinese rule name: %q", got)
	}
}
