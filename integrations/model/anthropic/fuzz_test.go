package anthropic

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/threads3/threads3/schema"
)

// FuzzStreamDecode feeds arbitrary bytes as the response body of the
// stream decoder: the SSE reader, the event mapping and the error paths
// must never panic and always terminate (EOF ends with io.EOF or a
// schema error).
func FuzzStreamDecode(f *testing.F) {
	f.Add("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"m\",\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\nevent: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\nevent: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	f.Add("event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded\"}}\n\n")
	f.Add("data: {not json\n\n")
	f.Add("event: ping\ndata: {}\n\ndata: null\n\n")
	f.Fuzz(func(t *testing.T, data string) {
		s := newStream(context.Background(), io.NopCloser(strings.NewReader(data)))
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
