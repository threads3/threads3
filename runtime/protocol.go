package runtime

import (
	"fmt"

	"github.com/threads3/framework/schema"
)

// validateProtocol checks a message list is provider-valid: roles
// alternate and every assistant tool_use is answered by a tool_result in
// the immediately following user message. Used after compaction and in
// tests.
func validateProtocol(msgs []schema.Message) error {
	for i, m := range msgs {
		if i > 0 && m.Role == msgs[i-1].Role {
			return fmt.Errorf("two consecutive %s messages at index %d",
				m.Role, i)
		}
		var ids []string
		for _, b := range m.Content {
			if b.Type == schema.BlockToolUse {
				ids = append(ids, b.ToolCallID)
			}
		}
		if len(ids) == 0 {
			continue
		}
		if i+1 >= len(msgs) {
			return fmt.Errorf("assistant tool_use at %d has no following message", i)
		}
		next := msgs[i+1]
		if next.Role != schema.RoleUser {
			return fmt.Errorf("tool_use at %d followed by %s, want user",
				i, next.Role)
		}
		got := map[string]bool{}
		for _, b := range next.Content {
			if b.Type == schema.BlockToolResult {
				got[b.ToolCallID] = true
			}
		}
		for _, cid := range ids {
			if !got[cid] {
				return fmt.Errorf("tool_use %s (msg %d) lacks tool_result in msg %d",
					cid, i, i+1)
			}
		}
	}
	return nil
}
