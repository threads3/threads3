package contextplan

import (
	"strings"
	"testing"

	"github.com/threads3/threads3/schema"
)

func TestTranscriptKeepsTextInMixedToolResult(t *testing.T) {
	got := transcript([]schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "c", Content: []schema.Block{
		{Type: schema.BlockText, Text: "visible text"},
		{Type: schema.BlockImage, Data: []byte{1, 2, 3}},
	}}}}})
	if !strings.Contains(got, "visible text") {
		t.Fatalf("transcript lost mixed result text: %q", got)
	}
}
