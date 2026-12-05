package deep

import (
	"fmt"
	"strings"

	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/schema"
)

func transcript(msgs []schema.Message) string {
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

const forkedContextMax = 32 * 1024

func forkedContext(msgs []schema.Message) string {
	if len(msgs) == 0 {
		return ""
	}
	return "<forked_context>\n" + strings.TrimSpace(clip.Tail(transcript(msgs), forkedContextMax)) + "\n</forked_context>"
}
