package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

// ——— TruncateArgs (Deep Agents TruncateArgsSettings) ———

// TruncateArgs is a lightweight pre-summarization optimization: when the
// request exceeds Trigger tokens (or TriggerFraction of the active model's
// context window), large string arguments on tool_use blocks in messages
// older than the last Keep messages are clipped to MaxChars runes.
type TruncateArgs struct {
	Trigger         int     `json:"trigger,omitempty"`          // tokens; default 30000
	TriggerFraction float64 `json:"trigger_fraction,omitempty"` // 0..1 of model MaxContext
	Keep            int     `json:"keep,omitempty"`             // recent messages untouched; default 6
	MaxChars        int     `json:"max_chars,omitempty"`        // max runes per string arg; default 1500
}

func (TruncateArgs) Name() string { return "truncate_args" }

const argTruncSuffix = "...(truncated to save context)"

func (ta TruncateArgs) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	req := c.Request
	trigger := ta.Trigger
	if ta.TriggerFraction > 0 && c.Capabilities.MaxContext > 0 {
		trigger = int(float64(c.Capabilities.MaxContext) * ta.TriggerFraction)
	}
	if trigger <= 0 {
		trigger = 30000
	}
	keep := ta.Keep
	if keep <= 0 {
		keep = 6
	}
	maxChars := ta.MaxChars
	if maxChars <= 0 {
		maxChars = 1500
	}
	before := estTokens(req)
	if before <= trigger || len(req.Messages) <= keep {
		return nil
	}
	cutoff := len(req.Messages) - keep
	msgs := append([]schema.Message(nil), req.Messages...)
	clipped := 0
	for mi := 0; mi < cutoff; mi++ {
		m := msgs[mi]
		if m.Role != schema.RoleAssistant {
			continue
		}
		changedMsg := false
		var newBlocks []schema.Block
		for bi, bl := range m.Content {
			if bl.Type != schema.BlockToolUse || len(bl.Input) <= maxChars {
				continue
			}
			var obj map[string]any
			if json.Unmarshal(bl.Input, &obj) != nil {
				continue
			}
			changedObj := false
			for k, v := range obj {
				s, ok := v.(string)
				if !ok || strings.HasSuffix(s, argTruncSuffix) {
					continue
				}
				if r := []rune(s); len(r) > maxChars {
					obj[k] = string(r[:maxChars]) + argTruncSuffix
					changedObj = true
					clipped++
				}
			}
			if !changedObj {
				continue
			}
			if !changedMsg {
				newBlocks = append([]schema.Block(nil), m.Content...)
				changedMsg = true
			}
			raw, err := json.Marshal(obj)
			if err == nil {
				newBlocks[bi].Input = raw
			}
		}
		if changedMsg {
			m.Content = newBlocks
			msgs[mi] = m
		}
	}
	if clipped > 0 {
		req.Messages = msgs
		c.Note(ta.Name(), fmt.Sprintf("truncated %d large tool argument(s): ~%d → ~%d tokens", clipped, before, estTokens(req)))
	}
	return nil
}

// headTailPreview renders a line-numbered head+tail preview modeled on
// Deep Agents' _message_eviction._create_content_preview.
func headTailPreview(text string, n int) string {
	lines := strings.Split(text, "\n")
	clipLine := func(s string) string {
		if r := []rune(s); len(r) > 300 {
			return string(r[:300]) + "..."
		}
		return s
	}
	if len(lines) <= n*2 {
		return clearedNote
	}
	var b strings.Builder
	b.WriteString("[earlier tool output condensed to head/tail preview — call the tool again if you need the middle lines]\n")
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "%4d\t%s\n", i+1, clipLine(lines[i]))
	}
	fmt.Fprintf(&b, "... [%d lines omitted] ...\n", len(lines)-n*2)
	for i := len(lines) - n; i < len(lines); i++ {
		fmt.Fprintf(&b, "%4d\t%s\n", i+1, clipLine(lines[i]))
	}
	return strings.TrimRight(b.String(), "\n")
}
