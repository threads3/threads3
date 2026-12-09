package openai

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/gif"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// respServer serves one canned Responses SSE body per request and records
// the request bodies.
type respServer struct {
	*httptest.Server
	Bodies [][]byte
}

func newRespServer(t *testing.T, bodies ...string) *respServer {
	t.Helper()
	rs := &respServer{}
	rs.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/responses") {
			w.WriteHeader(404)
			return
		}
		b, _ := io.ReadAll(r.Body)
		rs.Bodies = append(rs.Bodies, b)
		w.Header().Set("content-type", "text/event-stream")
		i := len(rs.Bodies) - 1
		if i >= len(bodies) {
			i = len(bodies) - 1
		}
		io.WriteString(w, bodies[i])
	}))
	t.Cleanup(rs.Close)
	return rs
}

func respClient(srv *respServer) *Client {
	return New(Config{APIKey: "k", BaseURL: srv.URL,
		Model: "gpt-test", API: "responses"})
}

func TestResponsesText(t *testing.T) {
	srv := newRespServer(t, `
event: response.output_item.added
data: {"type":"response.output_item.added","output_index":0,"item":{"type":"message"}}

event: response.output_text.delta
data: {"type":"response.output_text.delta","output_index":0,"delta":"Hello"}

event: response.output_text.delta
data: {"type":"response.output_text.delta","output_index":0,"delta":" world"}

event: response.completed
data: {"type":"response.completed","response":{"id":"r1","model":"gpt-test","status":"completed","usage":{"input_tokens":10,"output_tokens":4,"input_tokens_details":{"cached_tokens":3},"output_tokens_details":{"reasoning_tokens":1}}}}

`)
	m, _ := collect(t, respClient(srv), &model.Request{
		Messages: []schema.Message{{Role: schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}},
	})
	if m.StopReason != schema.StopEndTurn {
		t.Fatalf("stop = %q", m.StopReason)
	}
	var text string
	for _, b := range m.Content {
		text += b.Text
	}
	if text != "Hello world" {
		t.Fatalf("text = %q", text)
	}
	if m.Usage == nil || !m.Usage.Known || m.Usage.InputTokens != 7 ||
		m.Usage.CacheReadTokens != 3 || m.Usage.ReasoningTokens != 1 {
		t.Fatalf("usage = %+v", m.Usage)
	}
	// Request shape: store=false, no include without thinking.
	var req map[string]any
	json.Unmarshal(srv.Bodies[0], &req)
	if req["store"] != false {
		t.Fatal("store must be false")
	}
	if _, ok := req["include"]; ok {
		t.Fatal("include must be absent without thinking")
	}
	in := req["input"].([]any)
	msg := in[0].(map[string]any)
	if msg["type"] != "message" || msg["role"] != "user" {
		t.Fatalf("input[0] = %v", msg)
	}
}

const reasoningItemJSON = `{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"pondering"}],"encrypted_content":"ENC123"}`

func TestResponsesReasoningRoundTrip(t *testing.T) {
	srv := newRespServer(t,
		`
event: response.output_item.added
data: {"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs_1"}}

event: response.reasoning_summary_text.delta
data: {"type":"response.reasoning_summary_text.delta","output_index":0,"delta":"pondering"}

event: response.output_item.done
data: {"type":"response.output_item.done","output_index":0,"item":`+reasoningItemJSON+`}

event: response.completed
data: {"type":"response.completed","response":{"id":"r1","status":"completed","usage":{"input_tokens":5,"output_tokens":5}}}

`, `
event: response.completed
data: {"type":"response.completed","response":{"id":"r2","status":"completed","usage":{"input_tokens":6,"output_tokens":1}}}

`)
	c := respClient(srv)
	m, deltas := collect(t, c, &model.Request{
		Thinking: &model.Thinking{Effort: "low"},
		Messages: []schema.Message{{Role: schema.RoleUser,
			Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}},
	})
	var thinkDeltas []string
	for _, ev := range deltas {
		if ev.Type == model.EventThinkingDelta {
			thinkDeltas = append(thinkDeltas, ev.Delta)
		}
	}
	if len(thinkDeltas) != 1 || thinkDeltas[0] != "pondering" {
		t.Fatalf("thinking deltas: %v", thinkDeltas)
	}
	if len(m.Content) != 1 || m.Content[0].Type != schema.BlockThinking {
		t.Fatalf("content = %+v", m.Content)
	}
	raw := m.Content[0].ProviderMeta["openai.reasoning"]
	if string(raw) != reasoningItemJSON {
		t.Fatalf("reasoning meta = %s", raw)
	}
	// The thinking flag must request encrypted content.
	var req map[string]any
	json.Unmarshal(srv.Bodies[0], &req)
	if inc, _ := req["include"].([]any); len(inc) != 1 ||
		inc[0] != "reasoning.encrypted_content" {
		t.Fatalf("include = %v", req["include"])
	}
	if r, _ := req["reasoning"].(map[string]any); r["effort"] != "low" ||
		r["summary"] != "auto" {
		t.Fatalf("reasoning = %v", req["reasoning"])
	}

	// Second request replays the reasoning item verbatim.
	collect(t, c, &model.Request{
		Thinking: &model.Thinking{Effort: "low"},
		Messages: []schema.Message{*m},
	})
	// Verbatim check: the raw request body must embed the original item
	// bytes unchanged (re-marshal would reorder keys).
	if !strings.Contains(string(srv.Bodies[1]), reasoningItemJSON) {
		t.Fatalf("replayed reasoning not verbatim: %s", srv.Bodies[1])
	}
}

func TestResponsesFunctionCall(t *testing.T) {
	srv := newRespServer(t, `
event: response.output_item.added
data: {"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","call_id":"c1","name":"bash"}}

event: response.function_call_arguments.delta
data: {"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"com"}

event: response.function_call_arguments.delta
data: {"type":"response.function_call_arguments.delta","output_index":0,"delta":"mand\":\"ls\"}"}

event: response.output_item.done
data: {"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","call_id":"c1","name":"bash","arguments":"{\"command\":\"ls\"}"}}

event: response.completed
data: {"type":"response.completed","response":{"id":"r1","status":"completed","usage":{"input_tokens":5,"output_tokens":5}}}

`)
	m, _ := collect(t, respClient(srv), &model.Request{})
	if m.StopReason != schema.StopToolUse {
		t.Fatalf("stop = %q", m.StopReason)
	}
	if len(m.Content) != 1 || m.Content[0].Type != schema.BlockToolUse ||
		m.Content[0].ToolCallID != "c1" || m.Content[0].ToolName != "bash" {
		t.Fatalf("content = %+v", m.Content)
	}
	if string(m.Content[0].Input) != `{"command":"ls"}` {
		t.Fatalf("args = %s", m.Content[0].Input)
	}
}

// TestResponsesToolResultMapping verifies tool_result blocks become
// function_call_output items in the request input.
func TestResponsesToolResultMapping(t *testing.T) {
	srv := newRespServer(t, `
event: response.completed
data: {"type":"response.completed","response":{"id":"r1","status":"completed","usage":{"input_tokens":1,"output_tokens":1}}}

`)
	collect(t, respClient(srv), &model.Request{
		Messages: []schema.Message{
			{Role: schema.RoleAssistant, Content: []schema.Block{
				{Type: schema.BlockToolUse, ToolCallID: "c1",
					ToolName: "bash", Input: json.RawMessage(`{"command":"ls"}`)},
			}},
			{Role: schema.RoleUser, Content: []schema.Block{
				{Type: schema.BlockToolResult, ToolCallID: "c1",
					Content: []schema.Block{{Type: schema.BlockText, Text: "file.txt"}}},
				{Type: schema.BlockText, Text: "thanks"},
			}},
		},
	})
	var req map[string]any
	json.Unmarshal(srv.Bodies[0], &req)
	items, _ := req["input"].([]any)
	if len(items) != 3 {
		t.Fatalf("input items = %v", items)
	}
	fc := items[0].(map[string]any)
	if fc["type"] != "function_call" || fc["call_id"] != "c1" ||
		fc["name"] != "bash" {
		t.Fatalf("function_call item = %v", fc)
	}
	out := items[1].(map[string]any)
	if out["type"] != "function_call_output" || out["call_id"] != "c1" ||
		out["output"] != "file.txt" {
		t.Fatalf("function_call_output item = %v", out)
	}
	msg := items[2].(map[string]any)
	if msg["type"] != "message" || msg["role"] != "user" {
		t.Fatalf("user msg item = %v", msg)
	}
}

// TestResponsesToolResultImageOutputMapping verifies that media produced by a
// tool stays media on the Responses wire. Function outputs may legally be a
// list of input_text/input_image/input_file parts; flattening them to the
// chat-completions placeholder would let the model answer without ever seeing
// the image.
func TestResponsesToolResultImageOutputMapping(t *testing.T) {
	srv := newRespServer(t, `
event: response.completed
data: {"type":"response.completed","response":{"id":"r1","status":"completed","usage":{"input_tokens":1,"output_tokens":1}}}

`)
	png := []byte("\x89PNGfake")
	collect(t, respClient(srv), &model.Request{Messages: []schema.Message{
		{Role: schema.RoleAssistant, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "read-1", ToolName: "read_file", Input: json.RawMessage(`{"path":"shot.png"}`)},
		}},
		{Role: schema.RoleUser, Content: []schema.Block{
			{Type: schema.BlockToolResult, ToolCallID: "read-1", Content: []schema.Block{
				{Type: schema.BlockText, Text: "screenshot follows"},
				{Type: schema.BlockImage, MediaType: "image/png", Data: png},
			}},
		}},
	}})
	var req map[string]any
	if err := json.Unmarshal(srv.Bodies[0], &req); err != nil {
		t.Fatal(err)
	}
	items, _ := req["input"].([]any)
	if len(items) != 2 {
		t.Fatalf("input items = %v", items)
	}
	out := items[1].(map[string]any)
	if out["type"] != "function_call_output" || out["call_id"] != "read-1" {
		t.Fatalf("function_call_output item = %v", out)
	}
	parts, ok := out["output"].([]any)
	if !ok || len(parts) != 2 {
		t.Fatalf("tool output is not a two-part media list: %v", out["output"])
	}
	textPart := parts[0].(map[string]any)
	if textPart["type"] != "input_text" || textPart["text"] != "screenshot follows" {
		t.Fatalf("text output part = %v", textPart)
	}
	imagePart := parts[1].(map[string]any)
	wantURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
	if imagePart["type"] != "input_image" || imagePart["image_url"] != wantURL {
		t.Fatalf("image output part = %v", imagePart)
	}
}

// OpenAI accepts GIF input only when it is not animated. An animated GIF
// returned by read_file must therefore degrade to explicit text instead of
// being sent as input_image, because the provider would reject the whole
// follow-up request and the model would lose even the tool's text output.
func TestResponsesToolResultAnimatedGIFIsOmitted(t *testing.T) {
	srv := newRespServer(t, `
event: response.completed
data: {"type":"response.completed","response":{"id":"r1","status":"completed","usage":{"input_tokens":1,"output_tokens":1}}}

`)
	palette := []color.Color{color.Black, color.White}
	frame1 := image.NewPaletted(image.Rect(0, 0, 1, 1), palette)
	frame2 := image.NewPaletted(image.Rect(0, 0, 1, 1), palette)
	frame2.SetColorIndex(0, 0, 1)
	var encoded bytes.Buffer
	if err := gif.EncodeAll(&encoded, &gif.GIF{Image: []*image.Paletted{frame1, frame2}, Delay: []int{1, 1}}); err != nil {
		t.Fatal(err)
	}
	if frames, valid := gifImageFrameCount(encoded.Bytes()); !valid || frames != 2 {
		t.Fatalf("test fixture frame count=%d valid=%v, want animated 2/true", frames, valid)
	}
	var staticEncoded bytes.Buffer
	if err := gif.EncodeAll(&staticEncoded, &gif.GIF{Image: []*image.Paletted{frame1}, Delay: []int{1}}); err != nil {
		t.Fatal(err)
	}
	if frames, valid := gifImageFrameCount(staticEncoded.Bytes()); !valid || frames != 1 {
		t.Fatalf("static GIF frame count=%d valid=%v, want 1/true", frames, valid)
	}
	collect(t, respClient(srv), &model.Request{Messages: []schema.Message{
		{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "read-gif", ToolName: "read_file"}}},
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, ToolCallID: "read-gif", Content: []schema.Block{
			{Type: schema.BlockText, Text: "animation captured"},
			{Type: schema.BlockImage, MediaType: "image/gif", Data: encoded.Bytes()},
		}}}},
	}})
	var req map[string]any
	if err := json.Unmarshal(srv.Bodies[0], &req); err != nil {
		t.Fatal(err)
	}
	items, _ := req["input"].([]any)
	out := items[1].(map[string]any)
	parts, _ := out["output"].([]any)
	for _, part := range parts {
		partMap := part.(map[string]any)
		if partMap["type"] == "input_image" {
			t.Fatalf("animated GIF was sent as input_image: %v", parts)
		}
	}
	if len(parts) != 2 || parts[1].(map[string]any)["type"] != "input_text" ||
		!strings.Contains(parts[1].(map[string]any)["text"].(string), "non-animated GIF") {
		t.Fatalf("animated GIF did not degrade to an explicit text omission: %v", parts)
	}
}

// A block may carry both a provider-fetchable URL and inline bytes (for
// example after a host hydrates a stored reference). The URL is the value the
// Responses API will actually fetch, so unusable inline GIF bytes must not
// hide a usable remote image.
func TestResponsesImageURLTakesPrecedenceOverInlineGIFBytes(t *testing.T) {
	palette := []color.Color{color.Black, color.White}
	frame1 := image.NewPaletted(image.Rect(0, 0, 1, 1), palette)
	frame2 := image.NewPaletted(image.Rect(0, 0, 1, 1), palette)
	var encoded bytes.Buffer
	if err := gif.EncodeAll(&encoded, &gif.GIF{Image: []*image.Paletted{frame1, frame2}, Delay: []int{1, 1}}); err != nil {
		t.Fatal(err)
	}
	url, omission := responsesImageURL(schema.Block{Type: schema.BlockImage, MediaType: "image/gif", URL: "https://example.com/frame.png", Data: encoded.Bytes()})
	if omission != "" || url != "https://example.com/frame.png" {
		t.Fatalf("url=%q omission=%q, want usable URL preserved", url, omission)
	}
}

func TestResponsesIncompleteMaxTokens(t *testing.T) {
	srv := newRespServer(t, `
event: response.output_item.done
data: {"type":"response.output_item.done","output_index":0,"item":{"type":"message","content":[{"type":"output_text","text":"partial"}]}}

event: response.completed
data: {"type":"response.completed","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"input_tokens":1,"output_tokens":9}}}

`)
	m, _ := collect(t, respClient(srv), &model.Request{})
	if m.StopReason != schema.StopMaxTokens {
		t.Fatalf("stop = %q, want max_tokens", m.StopReason)
	}
}

func TestResponsesFailed(t *testing.T) {
	srv := newRespServer(t, `
event: response.failed
data: {"type":"response.failed","response":{"id":"r1","status":"failed","error":{"code":"rate_limit_exceeded","message":"slow down"}}}

`)
	c := respClient(srv)
	st, err := c.Stream(context.Background(), &model.Request{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = model.Collect(st, nil)
	if schema.CodeOf(err) != schema.CodeRateLimited {
		t.Fatalf("err = %v, want rate_limited", err)
	}
}

func TestResponsesMissingCompleted(t *testing.T) {
	srv := newRespServer(t, `
event: response.output_text.delta
data: {"type":"response.output_text.delta","output_index":0,"delta":"hi"}

`)
	c := respClient(srv)
	st, err := c.Stream(context.Background(), &model.Request{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = model.Collect(st, nil)
	if schema.CodeOf(err) != schema.CodeProviderUnavailable || !schema.IsRetryable(err) {
		t.Fatalf("err = %v, want retryable provider_unavailable", err)
	}
}

func TestResponsesImageBlocksEncodeAsInputImage(t *testing.T) {
	srv := newRespServer(t, `
event: response.completed
data: {"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}

`)
	c := respClient(srv)
	jpg := []byte("\xff\xd8\xff\xe0fake")
	st, err := c.Stream(context.Background(), &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockText, Text: "看图"},
		{Type: schema.BlockImage, MediaType: "image/jpeg", Data: jpg},
	}}}})
	if err == nil {
		model.Collect(st, nil)
	}
	if len(srv.Bodies) != 1 {
		t.Fatalf("bodies: %d", len(srv.Bodies))
	}
	var wire struct {
		Input []struct {
			Type    string `json:"type"`
			Role    string `json:"role"`
			Content []struct {
				Type     string `json:"type"`
				Text     string `json:"text"`
				ImageURL string `json:"image_url"`
			} `json:"content"`
		} `json:"input"`
	}
	if err := json.Unmarshal(srv.Bodies[0], &wire); err != nil {
		t.Fatal(err)
	}
	var parts = wire.Input[len(wire.Input)-1].Content
	if len(parts) != 2 || parts[0].Type != "input_text" || parts[1].Type != "input_image" {
		t.Fatalf("parts: %+v", parts)
	}
	if want := "data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(jpg); parts[1].ImageURL != want {
		t.Fatalf("image_url: %q", parts[1].ImageURL)
	}
}

// Streamed reasoning is the summary: the done item does not add it again,
// and summary parts are joined by newlines in the stream as in the item.
func TestResponsesReasoningSummaryPartsStreamOnce(t *testing.T) {
	srv := newRespServer(t, `
event: response.reasoning_summary_text.delta
data: {"type":"response.reasoning_summary_text.delta","output_index":0,"summary_index":0,"delta":"first"}

event: response.reasoning_summary_text.delta
data: {"type":"response.reasoning_summary_text.delta","output_index":0,"summary_index":1,"delta":"second"}

event: response.output_item.done
data: {"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"first"},{"type":"summary_text","text":"second"}]}}

event: response.output_item.done
data: {"type":"response.output_item.done","output_index":1,"item":{"type":"message","content":[{"type":"output_text","text":"ok"}]}}

event: response.completed
data: {"type":"response.completed","response":{"id":"r1","status":"completed","usage":{"input_tokens":5,"output_tokens":5}}}

`)
	m, _ := collect(t, respClient(srv), &model.Request{Thinking: &model.Thinking{Effort: "low"},
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}})
	if len(m.Content) == 0 || m.Content[0].Thinking != "first\nsecond" {
		t.Fatalf("thinking = %+v", m.Content)
	}
}
