package gemini

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/threads3/threads3/internal/sse"
	"github.com/threads3/threads3/schema"
)

// FuzzStreamDecode feeds arbitrary bytes as the generateContent stream:
// the SSE reader, the chunk mapping and the error paths must never panic
// and always terminate.
func FuzzStreamDecode(f *testing.F) {
	f.Add("data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hi\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":1}}\n\n")
	f.Add("data: {\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"t\",\"args\":{\"a\":1}}}]}}]}\n\n")
	f.Add("data: {not json\n\ndata: null\n\n")
	f.Add("data: {\"candidates\":[{\"finishReason\":\"SAFETY\"}]}\n\n")
	f.Fuzz(func(t *testing.T, data string) {
		s := &stream{ctx: context.Background(), body: io.NopCloser(strings.NewReader(data)),
			rd:    sse.NewReader(io.NopCloser(strings.NewReader(data))),
			model: "gemini-test"}
		defer s.Close()
		for i := 0; i < 100000; i++ {
			ev, err := s.Recv()
			if err != nil {
				return
			}
			if ev.Type == "message_done" && ev.Message != nil {
				checkMessage(t, ev.Message)
			}
		}
		t.Fatal("decoder emitted >100000 events without terminating")
	})
}

// checkMessage: a decoded message must marshal — an invalid RawMessage
// left in a tool input or provider meta would poison the next request.
func checkMessage(t *testing.T, msg *schema.Message) {
	t.Helper()
	if _, err := json.Marshal(msg); err != nil {
		t.Fatalf("decoded message does not marshal: %v", err)
	}
	for _, b := range msg.Content {
		if b.Type == schema.BlockToolUse && len(b.Input) > 0 && !json.Valid(b.Input) {
			t.Fatal("tool input is not valid JSON")
		}
	}
}
