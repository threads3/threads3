package agentkit

import (
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
)

// RemoveAll, as a message ID in an update of Messages, drops every
// earlier message (LangGraph's RemoveMessage(REMOVE_ALL_MESSAGES)):
// write [{ID: RemoveAll}, kept...] to replace the history.
const RemoveAll = "__remove_all__"

// Messages is the conversation channel. Its reducer is LangGraph's
// add_messages: updates append, a message whose ID already exists
// replaces it in place, RemoveAll resets, and consecutive tool-result
// messages merge into one user message (providers want every result of
// one assistant turn together).
var Messages = kernel.NewReducedChannel("messages", AddMessages)

// AddMessages is the Messages reducer.
func AddMessages(old, update []schema.Message) []schema.Message {
	out := slices.Clone(old)
	for _, m := range update {
		if m.ID == RemoveAll {
			out = out[:0]
			continue
		}
		if m.ID != "" {
			if i := slices.IndexFunc(out, func(o schema.Message) bool { return o.ID == m.ID }); i >= 0 {
				out[i] = m
				continue
			}
		}
		if n := len(out); n > 0 && onlyToolResults(m) && onlyToolResults(out[n-1]) {
			merged := out[n-1]
			merged.Content = append(slices.Clone(merged.Content), m.Content...)
			out[n-1] = merged
			continue
		}
		out = append(out, m)
	}
	return out
}

func onlyToolResults(m schema.Message) bool {
	return m.Role == schema.RoleUser && len(m.Content) > 0 &&
		!slices.ContainsFunc(m.Content, func(b schema.Block) bool { return b.Type != schema.BlockToolResult })
}

// UserText is a user message.
func UserText(text string) schema.Message {
	return schema.Message{ID: id.New("msg"), Role: schema.RoleUser, CreatedAt: time.Now().UTC(),
		Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

// AssistantText is an assistant message (e.g. a middleware's final answer).
func AssistantText(text string) schema.Message {
	return schema.Message{ID: id.New("msg"), Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, CreatedAt: time.Now().UTC(),
		Content: []schema.Block{{Type: schema.BlockText, Text: text}}}
}

// TextOf joins a message's text blocks.
func TextOf(m schema.Message) string {
	var parts []string
	for _, b := range m.Content {
		if b.Type == schema.BlockText && b.Text != "" {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// ToolUse is one tool call requested by the model.
type ToolUse struct {
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

// PendingToolUses returns the last assistant message's tool calls that
// have no result yet.
func PendingToolUses(msgs []schema.Message) []ToolUse {
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role != schema.RoleAssistant {
			continue
		}
		done := map[string]bool{}
		for _, m := range msgs[i+1:] {
			for _, b := range m.Content {
				if b.Type == schema.BlockToolResult {
					done[b.ToolCallID] = true
				}
			}
		}
		var out []ToolUse
		for _, b := range msgs[i].Content {
			if b.Type == schema.BlockToolUse && !done[b.ToolCallID] {
				out = append(out, ToolUse{ID: b.ToolCallID, Name: b.ToolName, Input: b.Input})
			}
		}
		return out
	}
	return nil
}

// closeDangling returns msgs with a synthetic error result for every
// tool call left without one (a thread given new input while calls were
// pending) — request-only, so providers accept the history.
func closeDangling(msgs []schema.Message) []schema.Message {
	answered := map[string]bool{}
	for _, m := range msgs {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult {
				answered[b.ToolCallID] = true
			}
		}
	}
	out := slices.Clone(msgs)
	for i := 0; i < len(out); i++ {
		if out[i].Role != schema.RoleAssistant {
			continue
		}
		var missing []schema.Block
		for _, b := range out[i].Content {
			if b.Type == schema.BlockToolUse && !answered[b.ToolCallID] {
				missing = append(missing, schema.Block{Type: schema.BlockToolResult, ToolCallID: b.ToolCallID, IsError: true,
					Content: []schema.Block{{Type: schema.BlockText, Text: "tool call cancelled: the conversation moved on before it ran"}}})
			}
		}
		switch {
		case len(missing) == 0:
		case i+1 < len(out) && onlyToolResults(out[i+1]):
			next := out[i+1]
			next.Content = append(slices.Clone(next.Content), missing...)
			out[i+1] = next
		default:
			out = slices.Insert(out, i+1, schema.Message{ID: id.New("msg"), Role: schema.RoleUser, Content: missing})
		}
	}
	return out
}
