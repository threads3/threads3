package prebuilt_test

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/schema"
)

func longTask(turns int) []schema.Message {
	msgs := []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "do it"}}}}
	for i := range turns {
		id := string(rune('a' + i))
		msgs = append(msgs,
			schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{
				{Type: schema.BlockThinking, Text: "secret thoughts"},
				{Type: schema.BlockToolUse, ToolCallID: id, ToolName: "echo", Input: json.RawMessage(`{"x":1}`)}}},
			schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: id,
				Content: []schema.Block{{Type: schema.BlockText, Text: "result " + id}}}}})
	}
	return msgs
}

func TestCutAtTurnBoundaries(t *testing.T) {
	msgs := longTask(4) // user, (assistant, result)×4
	if got := prebuilt.Cut(msgs, 0, 4); got != 5 || msgs[got].Role != schema.RoleAssistant {
		t.Fatalf("keep 4: cut %d", got)
	}
	// keepMessages 3 lands on a tool result: back to its call
	if got := prebuilt.Cut(msgs, 0, 3); got != 5 {
		t.Fatalf("keep 3: cut %d", got)
	}
	if got := prebuilt.Cut(msgs, 1<<20, 1); got != 0 {
		t.Fatalf("tail larger than everything: cut %d", got)
	}
	if got := prebuilt.Cut(msgs[:1], 0, 0); got != 0 && got != 1 {
		t.Fatalf("single message: cut %d", got)
	}
}

func TestContextLimit(t *testing.T) {
	if got := prebuilt.ContextLimit(1000, 0, 0); got != 800 {
		t.Fatalf("default: %d", got)
	}
	if got := prebuilt.ContextLimit(1000, 100, 0.5); got != 350 {
		t.Fatalf("configured: %d", got)
	}
	if prebuilt.ContextLimit(0, 0, 0.85) != 0 {
		t.Fatal("unknown window")
	}
}

func TestSummaryRequestIsProviderNeutral(t *testing.T) {
	req := prebuilt.SummaryRequest("", longTask(2))
	if req.System != prebuilt.CompactionPrompt || len(req.Tools) != 0 || req.MaxOutputTokens != prebuilt.SummaryMaxTokens || len(req.Messages) != 1 {
		t.Fatalf("request: %+v", req)
	}
	m := req.Messages[0]
	if m.Role != schema.RoleUser || len(m.Content) != 1 || m.Content[0].Type != schema.BlockText {
		t.Fatalf("one user text block: %+v", m)
	}
	text := m.Content[0].Text
	if !strings.Contains(text, "[tool call echo a]") || !strings.Contains(text, "result b") ||
		strings.Contains(text, "secret thoughts") || !strings.HasSuffix(text, prebuilt.SummaryDirective) {
		t.Fatalf("transcript: %q", text)
	}
}

func TestForkedContext(t *testing.T) {
	if prebuilt.ForkedContext(nil) != "" {
		t.Fatal("empty")
	}
	big := strings.Repeat("界", 20000) // 60 KB of 3-byte runes
	got := prebuilt.ForkedContext([]schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: big + "END"}}}})
	if !strings.HasPrefix(got, "<forked_context>\n") || !strings.HasSuffix(got, "END\n</forked_context>") || len(got) > 33*1024 || !utf8.ValidString(got) {
		t.Fatalf("forked context: %d bytes, valid=%v", len(got), utf8.ValidString(got))
	}
}
