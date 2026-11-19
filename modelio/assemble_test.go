package modelio

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/model"
)

func decode(t *testing.T, b json.RawMessage) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	return m
}

func TestAssembleChatCompletionChunks(t *testing.T) {
	raw := `data: {"id":"c1","object":"chat.completion.chunk","created":1795089273,"model":"deepseek-flash","choices":[{"index":0,"delta":{"role":"assistant","content":"","reasoning_content":"想"}}]}

data: {"id":"c1","choices":[{"index":0,"delta":{"reasoning_content":"一想"}}]}

data: {"id":"c1","choices":[{"index":0,"delta":{"content":"你好","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"render_ui","arguments":"{\"a\""}}]}}]}

data: {"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":":1}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":12345678901,"completion_tokens":5}}

data: [DONE]
`
	out, n, ok := Assemble(raw)
	if !ok || n != 4 {
		t.Fatalf("ok %v n %d", ok, n)
	}
	if !strings.HasPrefix(string(out), `{"id":"c1","model":"deepseek-flash","object":"chat.completion","created":1795089273,"choices":`) {
		t.Fatalf("field order: %s", out)
	}
	m := decode(t, out)
	ch := m["choices"].([]any)[0].(map[string]any)
	msg := ch["message"].(map[string]any)
	tc := msg["tool_calls"].([]any)[0].(map[string]any)
	if msg["content"] != "你好" || msg["reasoning_content"] != "想一想" || msg["role"] != "assistant" || ch["finish_reason"] != "tool_calls" ||
		tc["id"] != "call_1" || tc["function"].(map[string]any)["arguments"] != `{"a":1}` {
		t.Fatalf("assembled %s", out)
	}
	if !strings.Contains(string(out), `"prompt_tokens":12345678901`) {
		t.Fatalf("numbers kept exact: %s", out)
	}
}

func TestAssembleAnthropicAndResponses(t *testing.T) {
	anth := `event: message_start
data: {"type":"message_start","message":{"id":"m1","role":"assistant","content":[],"usage":{"input_tokens":10}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"嗯"}}

data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"t1","name":"get","input":{}}}

data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"q\":"}}

data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"\"x\"}"}}

data: {"type":"content_block_stop","index":1}

data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":7}}
`
	out, _, ok := Assemble(anth)
	m := decode(t, out)
	content := m["content"].([]any)
	if !ok || m["stop_reason"] != "tool_use" || content[0].(map[string]any)["thinking"] != "嗯" ||
		content[1].(map[string]any)["input"].(map[string]any)["q"] != "x" || m["usage"].(map[string]any)["output_tokens"] == nil || m["usage"].(map[string]any)["input_tokens"] == nil {
		t.Fatalf("anthropic %s", out)
	}
	resp := `data: {"type":"response.output_text.delta","delta":"hi"}

data: {"type":"response.completed","response":{"id":"r1","output":[{"type":"message","content":[{"type":"output_text","text":"hi"}]}]}}
`
	out, _, ok = Assemble(resp)
	if !ok || decode(t, out)["id"] != "r1" {
		t.Fatalf("responses %s", out)
	}
}

func TestAssembleRefusesWhatItCannotTrust(t *testing.T) {
	if _, _, ok := Assemble(`{"id":"x","choices":[]}`); ok {
		t.Fatal("a non-streaming body is not a stream")
	}
	if _, _, ok := Assemble("data: {\"id\":\"c1\",\"choices\":[]}\n\ndata: {\"id\":\"c1\",\"choi"); ok {
		t.Fatal("a cut data line keeps the raw stream")
	}
}

func TestSaveStoresTheAssembledResponse(t *testing.T) {
	raw := strings.Repeat(`data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"字"}}]}`+"\n\n", 200) + "data: [DONE]\n"
	ok := model.Attempt{Status: 200, Response: raw, ResponseBytes: len(raw)}
	failed := model.Attempt{Status: 500, Response: raw, ResponseBytes: len(raw)}
	cut := model.Attempt{Status: 200, Response: raw, ResponseBytes: len(raw), ResponseTruncated: true}
	for _, keep := range []bool{false, true} {
		s := Open(t.TempDir(), 0)
		s.KeepRawStream = keep
		sum, err := s.Save("run_1", "m", []model.Attempt{failed, cut, ok})
		if err != nil {
			t.Fatal(err)
		}
		ex, err := s.Get("run_1", sum.ID)
		if err != nil {
			t.Fatal(err)
		}
		last := ex.Attempts[2]
		if keep {
			if last.StreamDropped || last.Response != raw {
				t.Fatalf("KeepRawStream: %+v", last.StreamDropped)
			}
			continue
		}
		if !last.StreamDropped || last.StreamChunks != 200 || last.ResponseBytes != len(raw) || len(last.Response) > len(raw)/10 {
			t.Fatalf("assembled: dropped %v chunks %d bytes %d/%d", last.StreamDropped, last.StreamChunks, len(last.Response), len(raw))
		}
		if !strings.Contains(last.Response, strings.Repeat("字", 200)) {
			t.Fatalf("content: %s", last.Response)
		}
		if ex.Attempts[0].StreamDropped || ex.Attempts[1].StreamDropped || ex.Attempts[0].Response != raw {
			t.Fatal("failed and cut streams stay raw")
		}
		if sum.ResponseBytes != len(raw) {
			t.Fatalf("summary keeps the size on the wire: %d", sum.ResponseBytes)
		}
	}
}
