package runtime

import (
	"strings"
	"testing"

	"github.com/threads3/framework/schema"
)

func TestPromptOverrides(t *testing.T) {
	if prompt("", "d") != "d" || prompt("mine", "d") != "mine" || prompt(PromptOff, "d") != "" {
		t.Fatal("prompt")
	}
	repeated := strings.Repeat("x", 80)
	msgs := func() []schema.Message {
		tr := schema.Block{Type: schema.BlockToolResult, Content: []schema.Block{{Type: schema.BlockText, Text: repeated}}}
		return []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{tr}}, {Role: schema.RoleUser, Content: []schema.Block{tr}}}
	}
	m := msgs()
	m = markRepeatedToolResults(m, prompt("", repeatedNote))
	if len(m[1].Content[0].Content) != 2 {
		t.Fatal("default note missing")
	}
	m = msgs()
	m = markRepeatedToolResults(m, prompt(PromptOff, repeatedNote))
	m = appendBudgetNudge(m, 10, 9, prompt(PromptOff, turnBudgetNote))
	if len(m[1].Content) != 1 || len(m[1].Content[0].Content) != 1 {
		t.Fatalf("notes turned off still added: %+v", m[1])
	}
	m = msgs()
	m = appendBudgetNudge(m, 10, 9, prompt("only %d of %d left", turnBudgetNote))
	if got := m[1].Content[1].Text; got != "only 1 of 10 left" {
		t.Fatalf("custom nudge: %q", got)
	}
}

func TestCompactAt(t *testing.T) {
	if !compactionNeeded(801, 0, 1000, 0) || compactionNeeded(700, 0, 1000, 0) {
		t.Fatal("default 85%")
	}
	if !compactionNeeded(500, 0, 1000, 0.5) || compactionNeeded(990, 0, 1000, -1) {
		t.Fatal("configured / off")
	}
}
