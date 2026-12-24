package deep

import (
	"testing"
	"time"

	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func messageEntryForBudgetTest(t *testing.T, m schema.Message) log.Entry {
	t.Helper()
	e, err := log.Message.New(m)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestBudgetTotalsUseDurableEntriesAcrossCompaction(t *testing.T) {
	start := time.Now().Add(-time.Minute)
	user := schema.Message{Role: schema.RoleUser, CreatedAt: start,
		Content: []schema.Block{{Type: schema.BlockText, Text: "go"}}}
	assistant := schema.Message{Role: schema.RoleAssistant, CreatedAt: start.Add(time.Second),
		Content: []schema.Block{{Type: schema.BlockText, Text: "work"}},
		Usage:   &schema.Usage{InputTokens: 100, OutputTokens: 10, Known: true}}
	compaction, err := log.Compaction.New(log.CompactionData{Summary: "the first exchange is compacted"})
	if err != nil {
		t.Fatal(err)
	}

	totals, err := totalsFromEntries(nil, []log.Entry{
		messageEntryForBudgetTest(t, user),
		messageEntryForBudgetTest(t, assistant),
		compaction,
	})
	if err != nil {
		t.Fatal(err)
	}
	if totals.turns != 1 || totals.inputTokens != 100 || totals.outputTokens != 10 {
		t.Fatalf("totals after compaction %+v", totals)
	}
	if totals.start.IsZero() {
		t.Fatal("run start was not recovered from the durable user message")
	}

	// A fresh non-tool-result user input opens a new run. Durable accounting
	// must reset there rather than charging the previous run forever.
	nextUser := user
	nextUser.CreatedAt = start.Add(2 * time.Second)
	nextUser.Content = []schema.Block{{Type: schema.BlockText, Text: "next task"}}
	nextAssistant := assistant
	nextAssistant.CreatedAt = start.Add(3 * time.Second)
	nextAssistant.Usage = &schema.Usage{InputTokens: 3, OutputTokens: 2, Known: true}
	totals, err = totalsFromEntries(nil, []log.Entry{
		messageEntryForBudgetTest(t, user),
		messageEntryForBudgetTest(t, assistant),
		compaction,
		messageEntryForBudgetTest(t, nextUser),
		messageEntryForBudgetTest(t, nextAssistant),
	})
	if err != nil {
		t.Fatal(err)
	}
	if totals.turns != 1 || totals.inputTokens != 3 || totals.outputTokens != 2 {
		t.Fatalf("totals after a new user input %+v", totals)
	}
}

func TestPendingInputBoundaryIgnoresCompactionSummary(t *testing.T) {
	user := schema.Message{ID: "user-message", Role: schema.RoleUser, CreatedAt: time.Now(),
		Content: []schema.Block{{Type: schema.BlockText, Text: "go"}}}
	userEntry := messageEntryForBudgetTest(t, user)
	userEntry.ID = "user-entry"
	compaction, err := log.Compaction.New(log.CompactionData{Summary: "the first exchange is compacted"})
	if err != nil {
		t.Fatal(err)
	}
	compaction.ID = "compaction-entry"
	entries := []log.Entry{userEntry, compaction}
	view, err := log.BuildView(entries)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Messages) != 1 || view.Messages[0].ID != "compaction-entry" {
		t.Fatalf("compaction projection %+v", view.Messages)
	}
	_, pending, err := pendingInputBoundary(entries, view.Messages)
	if err != nil {
		t.Fatal(err)
	}
	if pending {
		t.Fatal("compaction summary was mistaken for fresh user input")
	}
}

func TestBudgetCountsReasoningOnce(t *testing.T) {
	// Output is the complete provider-reported completion. The reasoning
	// detail describes part of that same completion.
	m := schema.Message{Role: schema.RoleAssistant, Usage: &schema.Usage{
		Known: true, OutputTokens: 14213, ReasoningTokens: 11995,
	}}
	for _, tt := range []struct {
		limit int
		want  bool
	}{{24000, false}, {14214, false}, {14213, true}} {
		b := budgetMW{cfg: BudgetConfig{MaxOutputTokens: tt.limit}}
		got, err := b.exhausted(t.Context(), []schema.Message{m})
		if err != nil || got != tt.want {
			t.Errorf("limit %d: exhausted = %v, err = %v, want %v", tt.limit, got, err, tt.want)
		}
	}

	entries := []log.Entry{messageEntryForBudgetTest(t, m)}
	for _, kind := range []string{"subagent", "auxiliary"} {
		e, err := log.Usage.New(log.UsageData{Kind: kind, Usage: schema.Usage{
			Known: true, OutputTokens: 100, ReasoningTokens: 80,
		}})
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, e)
	}
	totals, err := totalsFromEntries(nil, entries)
	if err != nil {
		t.Fatal(err)
	}
	if totals.outputTokens != 14413 || totals.turns != 2 {
		t.Fatalf("durable totals = %+v, want 14413 output tokens and 2 turns", totals)
	}
}
