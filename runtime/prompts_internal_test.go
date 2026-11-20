package runtime

import (
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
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

func TestCompactLimitsPerAgent(t *testing.T) {
	e := &Engine{}
	def := func(c *agent.Compaction) agent.Definition { return agent.Definition{Compaction: c} }
	// none set: the engine's share both triggers and forces
	if n, f := e.compactLimitsFor(def(nil)).need(801, 0, 1000); !n || !f {
		t.Fatal("engine default 85% must trigger and force")
	}
	// a lower share compacts earlier, softly (the engine's share still forces)
	l := e.compactLimitsFor(def(&agent.Compaction{At: 0.6}))
	if n, f := l.need(600, 0, 1000); !n || f {
		t.Fatalf("60%%: need=%v forced=%v, want soft", n, f)
	}
	if _, f := l.need(801, 0, 1000); !f {
		t.Fatal("over the engine share stays forced")
	}
	// a higher share moves the forced share up too
	if n, _ := e.compactLimitsFor(def(&agent.Compaction{At: 0.95})).need(850, 0, 1000); n {
		t.Fatal("95%: 85% of the window must not trigger")
	}
	// a token trigger compacts before the share, softly
	if n, f := e.compactLimitsFor(def(&agent.Compaction{MaxTokens: 8000})).need(9000, 0, 100000); !n || f {
		t.Fatalf("max_tokens: need=%v forced=%v", n, f)
	}
	// a host that manages the context itself (CompactAt < 0) keeps it off
	off := &Engine{cfg: Config{CompactAt: -1}}
	if n, _ := off.compactLimitsFor(def(&agent.Compaction{At: 0.5, MaxTokens: 8000})).need(99000, 0, 100000); n {
		t.Fatal("CompactAt < 0 must ignore the agent's trigger")
	}
}
