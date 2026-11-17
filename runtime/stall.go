package runtime

import (
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/schema"
)

// Stall signals: request-time nudges that fight model thrashing. They
// are applied ONLY to the outgoing model request — never persisted to
// the store and never surfaced in events or the UI. Both transforms are
// deterministic in history, so recovery replays the same request, and
// only the last message changes for prompt caching.

// markRepeatedToolResults appends a note to any tool_result block whose
// concatenated text is >= 64 bytes and byte-identical to an earlier
// tool_result's text. The note goes on the LATER occurrence. msgs is
// never changed: the result is a copy as soon as one message changes.
func markRepeatedToolResults(msgs []schema.Message, note string) []schema.Message {
	if note == "" {
		return msgs
	}
	copied := false
	seen := map[string]bool{}
	for i := range msgs {
		if msgs[i].Role != schema.RoleUser {
			continue
		}
		var copyBlocks []schema.Block
		changed := false
		for j, b := range msgs[i].Content {
			if b.Type != schema.BlockToolResult {
				continue
			}
			text := toolResultText(b)
			if len(text) >= 64 && seen[text] {
				if copyBlocks == nil {
					copyBlocks = append([]schema.Block(nil), msgs[i].Content...)
				}
				copyBlocks[j].Content = append(append([]schema.Block(nil), b.Content...),
					schema.Block{Type: schema.BlockText, Text: note})
				changed = true
			}
			if len(text) >= 64 {
				seen[text] = true
			}
		}
		if changed {
			if !copied {
				msgs, copied = slices.Clone(msgs), true
			}
			msgs[i].Content = copyBlocks
		}
	}
	return msgs
}

// appendBudgetNudge appends the turn-budget reminder to the final
// message when the run is inside its last turns. remaining counts this
// turn, matching budgetReason's `run.Turn >= MaxTurns` cutoff. msgs is
// never changed (a nudge returns a copy).
func appendBudgetNudge(msgs []schema.Message, maxTurns, turn int, note string) []schema.Message {
	if maxTurns <= 0 || len(msgs) == 0 || note == "" {
		return msgs
	}
	remaining := maxTurns - turn
	if remaining <= 0 || remaining > maxInt(3, maxTurns/5) {
		return msgs
	}
	msgs = slices.Clone(msgs)
	msgs[len(msgs)-1].Content = append(
		append([]schema.Block(nil), msgs[len(msgs)-1].Content...),
		schema.Block{Type: schema.BlockText, Text: fmt.Sprintf(note, remaining, maxTurns)})
	return msgs
}

// toolResultText concatenates a tool_result's text blocks.
func toolResultText(b schema.Block) string {
	var sb strings.Builder
	for _, c := range b.Content {
		if c.Type == schema.BlockText {
			sb.WriteString(c.Text)
		}
	}
	return sb.String()
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
