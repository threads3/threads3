package runtime

import (
	"strings"
	"testing"

	"github.com/threads3/framework/schema"
)

func tr(callID, text string) schema.Block {
	return schema.Block{Type: schema.BlockToolResult, ToolCallID: callID,
		Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

func TestMarkRepeatedToolResults(t *testing.T) {
	long := strings.Repeat("same output ", 10) // >64B
	short := "tiny"
	msgs := []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{tr("a", long)}},
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}},
		{Role: schema.RoleUser, Content: []schema.Block{tr("b", long), tr("c", short)}},
		{Role: schema.RoleUser, Content: []schema.Block{tr("d", short)}},
		{Role: schema.RoleUser, Content: []schema.Block{tr("e", long)}},
	}
	msgs = markRepeatedToolResults(msgs, repeatedNote)
	// first occurrence untouched; b and e get the note; c/d too short
	if len(msgs[0].Content[0].Content) != 1 {
		t.Fatal("first result modified")
	}
	if len(msgs[2].Content[0].Content) != 2 || !strings.Contains(msgs[2].Content[0].Content[1].Text, "identical") {
		t.Fatal("second occurrence not marked")
	}
	if len(msgs[4].Content[0].Content) != 2 {
		t.Fatal("third occurrence not marked")
	}
	if len(msgs[2].Content[1].Content) != 1 || len(msgs[3].Content[0].Content) != 1 {
		t.Fatal("short results marked")
	}
	// deep copy: original blocks not aliased
	if &msgs[4].Content[0].Content[0] == &msgs[0].Content[0].Content[0] {
		t.Fatal("aliased content")
	}
}

func TestAppendBudgetNudge(t *testing.T) {
	msgs := []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}},
	}
	// plenty of turns: no nudge
	msgs = appendBudgetNudge(msgs, 50, 10, turnBudgetNote)
	if len(msgs[0].Content) != 1 {
		t.Fatal("nudge too early")
	}
	// inside max(3, 50/5)=10: nudge on the last message
	msgs = appendBudgetNudge(msgs, 50, 41, turnBudgetNote) // remaining 9 ≤ 10
	if len(msgs[0].Content) != 2 || !strings.Contains(msgs[0].Content[1].Text, "9 of 50 turns left") {
		t.Fatalf("nudge: %+v", msgs[0].Content)
	}
	// small budgets: floor of 3
	m2 := []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}
	m2 = appendBudgetNudge(m2, 8, 5, turnBudgetNote) // remaining 3 ≤ max(3,1)=3
	if len(m2[0].Content) != 2 {
		t.Fatal("small-budget nudge missing")
	}
	msgs = appendBudgetNudge(msgs, 0, 5, turnBudgetNote) // disabled
	if len(msgs[0].Content) != 2 {
		t.Fatal("maxTurns=0 nudged")
	}
}

// The request edits never change the list they get (it is the thread's
// shared history): a change returns a copy, no change returns the input.
func TestStallEditsCopyOnWrite(t *testing.T) {
	long := strings.Repeat("same output ", 10)
	msgs := []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{tr("a", long)}},
		{Role: schema.RoleUser, Content: []schema.Block{tr("b", long)}},
	}
	got := markRepeatedToolResults(msgs, repeatedNote)
	if len(msgs[1].Content[0].Content) != 1 || len(got[1].Content[0].Content) != 2 {
		t.Fatal("the input was changed, or the copy not marked")
	}
	got = appendBudgetNudge(msgs, 10, 9, turnBudgetNote)
	if len(msgs[1].Content) != 1 || len(got[1].Content) != 2 {
		t.Fatal("the nudge changed the input")
	}
	plain := []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{tr("a", "x")}}}
	if out := markRepeatedToolResults(plain, repeatedNote); &out[0] != &plain[0] {
		t.Fatal("copied without a change")
	}
}
