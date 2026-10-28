package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// CompactTool is modeled on Deep Agents' SummarizationToolMiddleware: a
// self-contained capability middleware that bundles (1) the
// `compact_conversation` tool, (2) system-prompt guidance, and (3) a
// before_model hook that folds all turns prior to the last compaction call
// into its summary.
type CompactTool struct {
	KeepRecent int `json:"keep_recent,omitempty"` // recent messages after the compaction point to keep; default 2
}

const compactToolName = "compact_conversation"
const compactMarkerPrefix = "[conversation_compacted]: "

func (CompactTool) Name() string { return "compact_tool" }

func (CompactTool) SystemPrompt(_ *runtime.ModelCall) string {
	return "You have access to `compact_conversation`. When you finish a major phase of work and the conversation history has grown long, you may call `compact_conversation` with a thorough summary of key facts, file paths, decisions, and remaining tasks to free context window space."
}

func (CompactTool) Tools() []tool.Tool {
	return []tool.Tool{
		tool.Func(tool.Spec{
			Name:        compactToolName,
			Version:     "1",
			Effect:      tool.EffectReadOnly,
			Description: "Compact earlier conversation turns into a concise summary to reclaim context window space.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"summary":{"type":"string","description":"Complete summary of key findings, file paths, decisions, and remaining work from earlier turns."}},"required":["summary"],"additionalProperties":false}`),
		}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
			var in struct {
				Summary string `json:"summary"`
			}
			if err := json.Unmarshal(c.Input, &in); err != nil || strings.TrimSpace(in.Summary) == "" {
				return tool.TextResult("summary must not be empty", true), nil
			}
			return tool.TextResult(compactMarkerPrefix+strings.TrimSpace(in.Summary), false), nil
		}),
	}
}

func (ct CompactTool) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	msgs := c.Request.Messages
	lastIdx := -1
	var summary string
	for i, m := range msgs {
		for _, bl := range m.Content {
			if bl.Type == schema.BlockToolResult && len(bl.Content) > 0 && strings.HasPrefix(bl.Content[0].Text, compactMarkerPrefix) {
				lastIdx = i
				summary = strings.TrimPrefix(bl.Content[0].Text, compactMarkerPrefix)
			}
		}
	}
	if lastIdx <= 0 || summary == "" {
		return nil
	}
	before := estTokens(c.Request)
	summaryMsg := schema.Message{
		Role: schema.RoleUser,
		Content: []schema.Block{{
			Type: schema.BlockText,
			Text: "<conversation_summary>\n" + summary + "\n</conversation_summary>",
		}},
	}
	out := make([]schema.Message, 0, 1+len(msgs)-lastIdx-1)
	out = append(out, summaryMsg)
	out = append(out, msgs[lastIdx+1:]...)
	c.Request.Messages = out
	c.Note(ct.Name(), fmt.Sprintf("folded %d earlier message(s) into compact_conversation summary: ~%d → ~%d tokens", lastIdx+1, before, estTokens(c.Request)))
	return nil
}
