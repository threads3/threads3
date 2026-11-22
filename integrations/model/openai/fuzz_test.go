package openai

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// FuzzStreamDecode feeds arbitrary bytes as the Chat Completions stream:
// the SSE reader, the chunk mapping and the error paths must never panic
// and always terminate.
func FuzzStreamDecode(f *testing.F) {
	f.Add("data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hi\"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n")
	f.Add("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"t\",\"arguments\":\"{\\\"a\\\":\"}}]}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"1}\"}}]}}]}\n\ndata: [DONE]\n\n")
	f.Add("data: {not json\n\ndata: null\n\n")
	f.Add("data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\ndata: [DONE]\n\n")
	f.Fuzz(func(t *testing.T, data string) {
		s := newStream(context.Background(), io.NopCloser(strings.NewReader(data)), "gpt-5")
		defer s.Close()
		checkStream(t, s)
	})
}

// FuzzResponsesDecode does the same for the Responses API stream.
func FuzzResponsesDecode(f *testing.F) {
	f.Add("data: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\",\"model\":\"gpt-5\"}}\n\ndata: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"i1\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"content_index\":0,\"delta\":\"hi\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n")
	f.Add("data: {not json\n\ndata: null\n\n")
	f.Add("data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"server_error\",\"message\":\"oops\"}}}\n\n")
	f.Fuzz(func(t *testing.T, data string) {
		s := newResponsesStream(context.Background(), io.NopCloser(strings.NewReader(data)), "gpt-5")
		defer s.Close()
		checkStream(t, s)
	})
}

// checkStream drains a decoded stream: no panic, terminates, and whatever
// it decoded marshals (invalid RawMessage would poison the next request).
type streamer interface {
	Recv() (model.StreamEvent, error)
	Close() error
}

func checkStream(t *testing.T, s streamer) {
	t.Helper()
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
