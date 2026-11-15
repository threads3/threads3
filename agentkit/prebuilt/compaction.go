package prebuilt

import (
	"context"
	"fmt"
	"strings"

	"github.com/threads3/framework/internal/clip"
	"github.com/threads3/framework/internal/tokens"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

// The compaction core shared by Summarization (request-only folds) and the
// engine's persisted compaction: one trigger, one cut, one summarizer
// request, one transcript. The hosts differ only in where the result goes
// (a channel the requests fold through, or the run's stored context).

// SummaryMaxTokens bounds a summary.
const SummaryMaxTokens = 4096

// SummaryDirective ends the summarizer's input so the model summarizes
// instead of continuing the task.
const SummaryDirective = "Produce the summary now, following the system instructions exactly. Do not call tools or continue the task."

// DefaultCompactAt is the share of the context window that triggers a
// summary when none is configured.
const DefaultCompactAt = 0.85

// ContextLimit is the largest context (estimated tokens) a request may
// carry before it is summarized: fraction (≤0 = DefaultCompactAt) of the
// window, less the reply's maximum output and a 5% margin. 0 = no limit
// (unknown window).
func ContextLimit(window, maxOut int64, fraction float64) int64 {
	if window <= 0 {
		return 0
	}
	if fraction <= 0 {
		fraction = DefaultCompactAt
	}
	return int64(float64(window)*fraction) - maxOut - window/20
}

// Cut is the number of leading messages a summary replaces: everything
// but a recent tail of at least keepMessages messages and keepTokens
// estimated tokens. The tail begins at a turn boundary — a user input or
// an assistant message — so every tool call stays with its result, also
// inside one long task (one user input, many tool turns). 0 = nothing to
// summarize.
func Cut(msgs []schema.Message, keepTokens int64, keepMessages int) int {
	i := len(msgs)
	for i > 0 && (len(msgs)-i < keepMessages || tokens.Messages(msgs[i:]) < keepTokens) {
		i--
	}
	for i > 0 && i < len(msgs) && !turnBoundary(msgs[i]) {
		i--
	}
	return i
}

// turnBoundary: a message a kept tail may start with.
func turnBoundary(m schema.Message) bool {
	return m.Role == schema.RoleAssistant || isUserInput(m)
}

// SummaryRequest is the summarizer call for msgs: system prompt (""
// = CompactionPrompt), the messages as one Markdown transcript (thinking
// dropped, media named, no tool_use blocks — valid for every provider
// without tool definitions) and the directive, no tools, SummaryMaxTokens.
func SummaryRequest(prompt string, msgs []schema.Message) *model.Request {
	if prompt == "" {
		prompt = CompactionPrompt
	}
	return &model.Request{
		System:          prompt,
		ToolChoice:      "none",
		MaxOutputTokens: SummaryMaxTokens,
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText,
			Text: "<conversation>\n" + Transcript(msgs) + "</conversation>\n\n" + SummaryDirective}}}},
	}
}

// Summarize runs req (SummaryRequest) on m and returns the reply.
func Summarize(ctx context.Context, m model.Model, req *model.Request) (*schema.Message, error) {
	st, err := m.Stream(ctx, req)
	if err != nil {
		return nil, err
	}
	msg, err := model.Collect(st, nil)
	if err == nil && msg == nil {
		err = fmt.Errorf("the summarizer returned no message")
	}
	return msg, err
}

// Transcript renders messages as Markdown (summarizer input, archived
// conversation history): each message under its role, tool calls with
// their input, tool results with their text, media by kind.
func Transcript(msgs []schema.Message) string {
	var b strings.Builder
	for _, m := range msgs {
		fmt.Fprintf(&b, "## %s\n\n", m.Role)
		for _, bl := range m.Content {
			switch bl.Type {
			case schema.BlockText:
				b.WriteString(bl.Text + "\n\n")
			case schema.BlockToolUse:
				fmt.Fprintf(&b, "[tool call %s %s] %s\n\n", bl.ToolName, bl.ToolCallID, bl.Input)
			case schema.BlockToolResult:
				fmt.Fprintf(&b, "[tool result %s] %s\n\n", bl.ToolCallID, schema.Text(bl.Content)+bl.Text)
			case schema.BlockImage, schema.BlockDocument, schema.BlockAudio, schema.BlockVideo:
				fmt.Fprintf(&b, "[%s]\n\n", bl.Type)
			}
		}
	}
	return b.String()
}

// forkedContextMax bounds ForkedContext (the most recent part is kept).
const forkedContextMax = 32 * 1024

// ForkedContext is a forked sub-agent's view of its parent's conversation
// (the engine's task mode fork, deep's task fork): the Transcript of msgs,
// its last 32 KiB, in <forked_context>; "" without messages.
func ForkedContext(msgs []schema.Message) string {
	if len(msgs) == 0 {
		return ""
	}
	return "<forked_context>\n" + strings.TrimSpace(clip.Tail(Transcript(msgs), forkedContextMax)) + "\n</forked_context>"
}
