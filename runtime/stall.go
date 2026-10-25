package runtime

import (
	"fmt"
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
// tool_result's text. The note goes on the LATER occurrence.
func markRepeatedToolResults(msgs []schema.Message) {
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
					schema.Block{Type: schema.BlockText, Text: "[threads3] This result is identical to an earlier tool result in this conversation; nothing has changed. If you are going in circles, stop and report what you found and what is blocking you."})
				changed = true
			}
			if len(text) >= 64 {
				seen[text] = true
			}
		}
		if changed {
			msgs[i].Content = copyBlocks
		}
	}
}

// appendBudgetNudge appends the turn-budget reminder to the final
// message when the run is inside its last turns. remaining counts this
// turn, matching budgetReason's `run.Turn >= MaxTurns` cutoff.
func appendBudgetNudge(msgs []schema.Message, maxTurns, turn int) {
	if maxTurns <= 0 || len(msgs) == 0 {
		return
	}
	remaining := maxTurns - turn
	if remaining <= 0 || remaining > maxInt(3, maxTurns/5) {
		return
	}
	msgs[len(msgs)-1].Content = append(
		append([]schema.Block(nil), msgs[len(msgs)-1].Content...),
		schema.Block{Type: schema.BlockText, Text: fmt.Sprintf(
			"[threads3] Turn budget: %d of %d turns left. If you cannot finish within them, stop calling tools and report what you did, what you found and what is blocking you.", remaining, maxTurns)})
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
