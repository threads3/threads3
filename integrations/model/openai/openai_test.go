package openai

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/modeltest"
	"github.com/threads3/threads3/schema"
)

func server(t *testing.T, status int, body string, lastBody *[]byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if lastBody != nil {
			*lastBody = b
		}
		if status != 200 {
			w.WriteHeader(status)
			io.WriteString(w, body)
			return
		}
		w.Header().Set("content-type", "text/event-stream")
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func clientFor(srv *httptest.Server, extra func(*Config)) *Client {
	cfg := Config{APIKey: "k", BaseURL: srv.URL, Model: "gpt-test"}
	if extra != nil {
		extra(&cfg)
	}
	return New(cfg)
}

// collect streams req and checks the reply against the model contract.
func collect(t *testing.T, c *Client, req *model.Request) (*schema.Message, []model.StreamEvent) {
	t.Helper()
	return modeltest.Stream(t, c, req)
}

const textSSE = `data: {"id":"chatcmpl-1","model":"gpt-test","created":1700000000,"choices":[{"index":0,"delta":{"role":"assistant","content":"Hel"},"finish_reason":null}]}

data: {"id":"chatcmpl-1","model":"gpt-test","choices":[{"index":0,"delta":{"content":"lo"},"finish_reason":null}]}

data: {"id":"chatcmpl-1","model":"gpt-test","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: {"id":"chatcmpl-1","model":"gpt-test","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":5},"completion_tokens_details":{"reasoning_tokens":2}}}

data: [DONE]

`

func TestPlainText(t *testing.T) {
	srv := server(t, 200, textSSE, nil)
	c := clientFor(srv, nil)
	msg, deltas := collect(t, c, &model.Request{
		System:   "sys",
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}},
	})
	if msg.ID != "chatcmpl-1" || msg.Model != "gpt-test" {
		t.Fatalf("msg = %+v", msg)
	}
	if msg.CreatedAt.Unix() != 1700000000 {
		t.Fatalf("created = %v", msg.CreatedAt)
	}
	if len(msg.Content) != 1 || msg.Content[0].Text != "Hello" {
		t.Fatalf("content = %+v", msg.Content)
	}
	if msg.StopReason != schema.StopEndTurn {
		t.Fatalf("stop = %q", msg.StopReason)
	}
	if !msg.Usage.Known || msg.Usage.InputTokens != 7 ||
		msg.Usage.OutputTokens != 4 || msg.Usage.CacheReadTokens != 5 ||
		msg.Usage.ReasoningTokens != 2 {
		t.Fatalf("usage = %+v", msg.Usage)
	}
	if len(deltas) != 2 {
		t.Fatalf("deltas = %+v", deltas)
	}
}

const toolSSE = `data: {"id":"c2","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"f1","arguments":""}}]},"finish_reason":null}]}

data: {"id":"c2","choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"f2","arguments":""}}]},"finish_reason":null}]}

data: {"id":"c2","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"x\":"}},{"index":1,"function":{"arguments":"{\"y\":"}}]},"finish_reason":null}]}

data: {"id":"c2","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}},{"index":1,"function":{"arguments":"2}"}}]},"finish_reason":null}]}

data: {"id":"c2","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}

data: {"id":"c2","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":9}}

data: [DONE]

`

func TestMultiToolDeltasByIndex(t *testing.T) {
	srv := server(t, 200, toolSSE, nil)
	c := clientFor(srv, nil)
	msg, _ := collect(t, c, &model.Request{
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "go"}}}},
	})
	if msg.StopReason != schema.StopToolUse {
		t.Fatalf("stop = %q", msg.StopReason)
	}
	if len(msg.Content) != 2 {
		t.Fatalf("content = %+v", msg.Content)
	}
	var a, b map[string]int
	if err := json.Unmarshal(msg.Content[0].Input, &a); err != nil {
		t.Fatalf("input0: %v", err)
	}
	if err := json.Unmarshal(msg.Content[1].Input, &b); err != nil {
		t.Fatalf("input1: %v", err)
	}
	if msg.Content[0].ToolCallID != "call_a" || msg.Content[0].ToolName != "f1" || a["x"] != 1 {
		t.Fatalf("block0 = %+v", msg.Content[0])
	}
	if msg.Content[1].ToolCallID != "call_b" || msg.Content[1].ToolName != "f2" || b["y"] != 2 {
		t.Fatalf("block1 = %+v", msg.Content[1])
	}
}

const reasoningSSE = `data: {"id":"r1","choices":[{"index":0,"delta":{"reasoning_content":"think "},"finish_reason":null}]}

data: {"id":"r1","choices":[{"index":0,"delta":{"reasoning_content":"hard"},"finish_reason":null}]}

data: {"id":"r1","choices":[{"index":0,"delta":{"content":"answer"},"finish_reason":null}]}

data: {"id":"r1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]

`

func TestReasoningContentCaptured(t *testing.T) {
	srv := server(t, 200, reasoningSSE, nil)
	c := clientFor(srv, func(cfg *Config) { cfg.ProviderName = "deepseek" })
	msg, deltas := collect(t, c, &model.Request{
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "q"}}}},
	})
	if c.Info().Provider != "deepseek" {
		t.Fatalf("provider = %q", c.Info().Provider)
	}
	if len(msg.Content) != 2 {
		t.Fatalf("content = %+v", msg.Content)
	}
	if msg.Content[0].Type != schema.BlockThinking || msg.Content[0].Thinking != "think hard" {
		t.Fatalf("thinking = %+v", msg.Content[0])
	}
	if msg.Content[1].Type != schema.BlockText || msg.Content[1].Text != "answer" {
		t.Fatalf("text = %+v", msg.Content[1])
	}
	// Usage never arrived: Known must be false.
	if msg.Usage == nil || msg.Usage.Known {
		t.Fatalf("usage = %+v", msg.Usage)
	}
	var sawThinking bool
	for _, d := range deltas {
		if d.Type == model.EventThinkingDelta {
			sawThinking = true
		}
	}
	if !sawThinking {
		t.Fatal("no thinking_delta emitted")
	}
}

func TestToolResultMapping(t *testing.T) {
	var lastBody []byte
	srv := server(t, 200, textSSE, &lastBody)
	c := clientFor(srv, nil)
	req := &model.Request{
		Messages: []schema.Message{
			{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "do it"}}},
			{Role: schema.RoleAssistant, Content: []schema.Block{
				{Type: schema.BlockThinking, Thinking: "hmm", Signature: "s"},
				{Type: schema.BlockText, Text: "calling"},
				{Type: schema.BlockToolUse, ToolCallID: "call_1", ToolName: "f",
					Input: json.RawMessage(`{"a":1}`)},
			}},
			{Role: schema.RoleUser, Content: []schema.Block{
				{Type: schema.BlockToolResult, ToolCallID: "call_1",
					Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}},
			}},
		},
		Tools:    []model.ToolDef{{Name: "f", Description: "d", InputSchema: json.RawMessage(`{"type":"object"}`)}},
		Thinking: &model.Thinking{Effort: "high"},
	}
	if _, err := c.Stream(context.Background(), req); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var wire struct {
		Messages []struct {
			Role       string `json:"role"`
			Content    any    `json:"content"`
			ToolCallID string `json:"tool_call_id"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
		ReasoningEffort string `json:"reasoning_effort"`
		StreamOptions   struct {
			IncludeUsage bool `json:"include_usage"`
		} `json:"stream_options"`
	}
	if err := json.Unmarshal(lastBody, &wire); err != nil {
		t.Fatalf("body: %v", err)
	}
	if wire.ReasoningEffort != "high" {
		t.Fatalf("reasoning_effort = %q", wire.ReasoningEffort)
	}
	if !wire.StreamOptions.IncludeUsage {
		t.Fatal("include_usage missing")
	}
	if len(wire.Messages) != 3 {
		t.Fatalf("messages = %+v", wire.Messages)
	}
	// Assistant: content "calling", tool_calls round-trip; thinking dropped.
	asst := wire.Messages[1]
	if asst.Content != "calling" {
		t.Fatalf("assistant content = %v", asst.Content)
	}
	if len(asst.ToolCalls) != 1 || asst.ToolCalls[0].ID != "call_1" ||
		asst.ToolCalls[0].Function.Name != "f" ||
		asst.ToolCalls[0].Function.Arguments != `{"a":1}` {
		t.Fatalf("tool_calls = %+v", asst.ToolCalls)
	}
	// tool_result became a role:tool message.
	tool := wire.Messages[2]
	if tool.Role != "tool" || tool.ToolCallID != "call_1" || tool.Content != "done" {
		t.Fatalf("tool message = %+v", tool)
	}
}

func TestToolResultsBeforeUserParts(t *testing.T) {
	// [text, tool_result, tool_result] must emit tool messages first so
	// they can directly follow the assistant tool_calls message.
	var lastBody []byte
	srv := server(t, 200, textSSE, &lastBody)
	c := clientFor(srv, nil)
	req := &model.Request{
		Messages: []schema.Message{
			{Role: schema.RoleUser, Content: []schema.Block{
				{Type: schema.BlockText, Text: "more"},
				{Type: schema.BlockToolResult, ToolCallID: "call_a",
					Content: []schema.Block{{Type: schema.BlockText, Text: "ra"}}},
				{Type: schema.BlockToolResult, ToolCallID: "call_b",
					Content: []schema.Block{{Type: schema.BlockText, Text: "rb"}}},
			}},
		},
	}
	if _, err := c.Stream(context.Background(), req); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var wire struct {
		Messages []struct {
			Role       string `json:"role"`
			ToolCallID string `json:"tool_call_id"`
			Content    any    `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(lastBody, &wire); err != nil {
		t.Fatalf("body: %v", err)
	}
	if len(wire.Messages) != 3 {
		t.Fatalf("messages = %+v", wire.Messages)
	}
	if wire.Messages[0].Role != "tool" || wire.Messages[0].ToolCallID != "call_a" ||
		wire.Messages[1].Role != "tool" || wire.Messages[1].ToolCallID != "call_b" ||
		wire.Messages[2].Role != "user" {
		t.Fatalf("order = %+v", wire.Messages)
	}
	parts, _ := wire.Messages[2].Content.([]any)
	if len(parts) != 1 {
		t.Fatalf("user parts = %v", parts)
	}
}

func TestSendReasoningContent(t *testing.T) {
	var lastBody []byte
	srv := server(t, 200, textSSE, &lastBody)
	c := clientFor(srv, func(cfg *Config) { cfg.SendReasoningContent = true })
	req := &model.Request{
		Messages: []schema.Message{
			{Role: schema.RoleAssistant, Content: []schema.Block{
				{Type: schema.BlockThinking, Thinking: "hmm "},
				{Type: schema.BlockThinking, Thinking: "yes"},
				{Type: schema.BlockText, Text: "ok"},
			}},
		},
	}
	if _, err := c.Stream(context.Background(), req); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var wire struct {
		Messages []struct {
			Role             string `json:"role"`
			ReasoningContent string `json:"reasoning_content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(lastBody, &wire); err != nil {
		t.Fatalf("body: %v", err)
	}
	if wire.Messages[0].ReasoningContent != "hmm yes" {
		t.Fatalf("reasoning_content = %q", wire.Messages[0].ReasoningContent)
	}
}

func TestSendEmptyReasoningContentForForeignToolCalls(t *testing.T) {
	var lastBody []byte
	srv := server(t, 200, textSSE, &lastBody)
	c := clientFor(srv, func(cfg *Config) { cfg.SendReasoningContent = true })
	req := &model.Request{
		Messages: []schema.Message{
			{Role: schema.RoleAssistant, Content: []schema.Block{
				{Type: schema.BlockToolUse, ToolCallID: "call_foreign", ToolName: "read_file", Input: json.RawMessage(`{"path":"x"}`)},
			}},
		},
	}
	if _, err := c.Stream(context.Background(), req); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var wire struct {
		Messages []struct {
			ReasoningContent *string `json:"reasoning_content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(lastBody, &wire); err != nil {
		t.Fatalf("body: %v", err)
	}
	if wire.Messages[0].ReasoningContent == nil || *wire.Messages[0].ReasoningContent != "" {
		t.Fatalf("reasoning_content presence/value = %v", wire.Messages[0].ReasoningContent)
	}
}

func TestNoReasoningContentByDefault(t *testing.T) {
	var lastBody []byte
	srv := server(t, 200, textSSE, &lastBody)
	c := clientFor(srv, nil)
	req := &model.Request{
		Messages: []schema.Message{
			{Role: schema.RoleAssistant, Content: []schema.Block{
				{Type: schema.BlockThinking, Thinking: "hmm"},
			}},
		},
	}
	if _, err := c.Stream(context.Background(), req); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if strings.Contains(string(lastBody), "reasoning_content") {
		t.Fatalf("unexpected reasoning_content: %s", lastBody)
	}
}

func TestTruncatedStream(t *testing.T) {
	truncated := `data: {"id":"t1","choices":[{"index":0,"delta":{"content":"par"},"finish_reason":null}]}

`
	srv := server(t, 200, truncated, nil)
	c := clientFor(srv, nil)
	st, err := c.Stream(context.Background(), &model.Request{
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "x"}}}},
	})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_, err = model.Collect(st, nil)
	se, ok := err.(*schema.Error)
	if !ok {
		t.Fatalf("err = %T %v", err, err)
	}
	if se.Code != schema.CodeProviderUnavailable || !se.Retryable {
		t.Fatalf("err = %+v", se)
	}
}

func TestDoneWithoutFinishReason(t *testing.T) {
	body := `data: {"id":"t2","choices":[{"index":0,"delta":{"content":"x"},"finish_reason":null}]}

data: [DONE]

`
	srv := server(t, 200, body, nil)
	c := clientFor(srv, nil)
	st, err := c.Stream(context.Background(), &model.Request{
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "x"}}}},
	})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_, err = model.Collect(st, nil)
	if schema.CodeOf(err) != schema.CodeProviderUnavailable {
		t.Fatalf("err = %v", err)
	}
}

func TestHTTPErrorMapping(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		body      string
		wantCode  schema.Code
		wantRetry bool
	}{
		{"429", 429, `{"error":{"message":"rate"}}`, schema.CodeRateLimited, true},
		{"500", 500, `{"error":{"message":"oops"}}`, schema.CodeProviderUnavailable, true},
		{"401", 401, `{"error":{"message":"key"}}`, schema.CodePolicyDenied, false},
		{"400", 400, `{"error":{"message":"bad"}}`, schema.CodeInvalidInput, false},
		{"400 ctx", 400, `{"error":{"code":"context_length_exceeded","message":"too long"}}`, schema.CodeContextOverflow, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := server(t, tt.status, tt.body, nil)
			c := clientFor(srv, nil)
			_, err := c.Stream(context.Background(), &model.Request{
				Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "x"}}}},
			})
			if err == nil {
				t.Fatal("expected error")
			}
			se, ok := err.(*schema.Error)
			if !ok {
				t.Fatalf("err = %T", err)
			}
			if se.Code != tt.wantCode || se.Retryable != tt.wantRetry {
				t.Fatalf("got %+v", se)
			}
		})
	}
}

func Test429RetryAfter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(429)
		io.WriteString(w, `{"error":{"message":"rate"}}`)
	}))
	defer srv.Close()
	c := clientFor(srv, nil)
	_, err := c.Stream(context.Background(), &model.Request{
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "x"}}}},
	})
	se, ok := err.(*schema.Error)
	if !ok {
		t.Fatalf("err = %T", err)
	}
	if se.Code != schema.CodeRateLimited {
		t.Fatalf("code = %v", se.Code)
	}
	if d, _ := se.Details["retry_after"].(time.Duration); d != 5*time.Second {
		t.Fatalf("retry_after = %v", se.Details)
	}
}

func TestImageBlocksEncodeAsImageURLDataURIs(t *testing.T) {
	var last []byte
	srv := server(t, 200, textSSE, &last)
	c := clientFor(srv, nil)
	png := []byte("\x89PNG\r\n\x1a\nfake")
	collect(t, c, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockText, Text: "这张图里有什么？"},
		{Type: schema.BlockImage, MediaType: "image/png", Data: png},
		{Type: schema.BlockImage, URL: "https://example.com/a.jpg"},
	}}}})
	var wire struct {
		Messages []struct {
			Role    string `json:"role"`
			Content []struct {
				Type     string `json:"type"`
				Text     string `json:"text"`
				ImageURL struct {
					URL string `json:"url"`
				} `json:"image_url"`
			} `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(last, &wire); err != nil {
		t.Fatal(err)
	}
	parts := wire.Messages[len(wire.Messages)-1].Content
	if len(parts) != 3 || parts[0].Type != "text" || parts[1].Type != "image_url" || parts[2].Type != "image_url" {
		t.Fatalf("parts: %+v", parts)
	}
	if want := "data:image/png;base64," + base64.StdEncoding.EncodeToString(png); parts[1].ImageURL.URL != want {
		t.Fatalf("data URI: %q", parts[1].ImageURL.URL)
	}
	if parts[2].ImageURL.URL != "https://example.com/a.jpg" {
		t.Fatalf("url: %q", parts[2].ImageURL.URL)
	}
}

// A user message mixing a tool_result with a trailing text block
// (the stall-signal shape) serializes as role:tool then role:user.
func TestMixedToolResultText(t *testing.T) {
	var last []byte
	srv := server(t, 200, textSSE, &last)
	defer srv.Close()
	c := clientFor(srv, nil)
	msg := schema.Message{Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockToolResult, ToolCallID: "call_1",
			Content: []schema.Block{{Type: schema.BlockText, Text: "out"}}},
		{Type: schema.BlockText, Text: "[threads3] nudge"},
	}}
	collect(t, c, &model.Request{Messages: []schema.Message{msg}})
	var body struct {
		Messages []struct {
			Role       string          `json:"role"`
			ToolCallID string          `json:"tool_call_id"`
			Content    json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(last, &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Messages) != 2 || body.Messages[0].Role != "tool" || body.Messages[0].ToolCallID != "call_1" || body.Messages[1].Role != "user" {
		t.Fatalf("wire shape: %+v", body.Messages)
	}
}

// response_format json_schema is sent only when the client enables it.
func TestResponseFormat(t *testing.T) {
	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}},
		ResponseFormat: &model.ResponseFormat{Name: "final_answer", Schema: json.RawMessage(`{"type":"object"}`)}}
	off := &Client{cfg: Config{Model: "m"}}
	b, err := off.buildRequest(req)
	if err != nil || strings.Contains(string(b), "response_format") {
		t.Fatalf("disabled: %s %v", b, err)
	}
	on := &Client{cfg: Config{Model: "m", StructuredOutput: true}}
	b, err = on.buildRequest(req)
	if err != nil || !strings.Contains(string(b), `"response_format":{"json_schema":{"name":"final_answer","schema":{"type":"object"}},"type":"json_schema"}`) {
		t.Fatalf("enabled: %s %v", b, err)
	}
	if !on.Capabilities().StructuredOutput || off.Capabilities().StructuredOutput {
		t.Fatal("capability")
	}
}

// PDFs go as "file" parts where the endpoint takes them (also hoisted out of
// tool results), else as a text note.
func TestDocumentBlocks(t *testing.T) {
	pdf := []byte("%PDF-1.7 fake")
	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockDocument, MediaType: "application/pdf", Data: pdf, Name: "a.pdf"},
	}}}}
	var last []byte
	srv := server(t, 200, textSSE, &last)
	collect(t, clientFor(srv, func(c *Config) { c.Documents = true }), req)
	want := `"file_data":"data:application/pdf;base64,` + base64.StdEncoding.EncodeToString(pdf) + `"`
	if !strings.Contains(string(last), `"type":"file"`) || !strings.Contains(string(last), want) || !strings.Contains(string(last), `"filename":"a.pdf"`) {
		t.Fatalf("file part: %s", last)
	}
	collect(t, clientFor(srv, nil), req)
	if strings.Contains(string(last), "file_data") || !strings.Contains(string(last), "does not take file input") {
		t.Fatalf("note: %s", last)
	}
}

// Sampling settings reach the wire; a reasoning request drops them.
func TestSamplingParams(t *testing.T) {
	temp, topP := 0.3, 0.9
	msgs := []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}
	c := &Client{cfg: Config{Model: "m"}}
	b, _ := c.buildRequest(&model.Request{Messages: msgs, Temperature: &temp, TopP: &topP, Stop: []string{"END"}})
	if s := string(b); !strings.Contains(s, `"temperature":0.3`) || !strings.Contains(s, `"top_p":0.9`) || !strings.Contains(s, `"stop":["END"]`) {
		t.Fatalf("chat: %s", s)
	}
	b, _ = c.buildRequest(&model.Request{Messages: msgs, Temperature: &temp, TopP: &topP, Thinking: &model.Thinking{Effort: "high"}})
	if s := string(b); strings.Contains(s, "temperature") || strings.Contains(s, "top_p") || !strings.Contains(s, `"reasoning_effort":"high"`) {
		t.Fatalf("reasoning: %s", s)
	}
	b, _ = c.buildResponsesRequest(&model.Request{Messages: msgs, TopP: &topP})
	if !strings.Contains(string(b), `"top_p":0.9`) {
		t.Fatalf("responses: %s", b)
	}
}

func TestAudioParts(t *testing.T) {
	wav := schema.Block{Type: schema.BlockAudio, MediaType: "audio/wav", Data: []byte("RIFF"), Name: "a.wav"}
	if p := New(Config{Audio: true}).contentPart(wav); p["type"] != "input_audio" || p["input_audio"].(map[string]any)["format"] != "wav" {
		t.Fatalf("audio part: %v", p)
	}
	if p := New(Config{}).contentPart(wav); p["type"] != "text" || !strings.Contains(p["text"].(string), "omitted") {
		t.Fatalf("audio without support: %v", p)
	}
	if p := New(Config{Audio: true}).contentPart(schema.Block{Type: schema.BlockVideo, MediaType: "video/mp4"}); p["type"] != "text" {
		t.Fatalf("video: %v", p)
	}
}
