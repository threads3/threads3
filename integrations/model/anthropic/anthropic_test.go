package anthropic

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

// server returns an httptest server that replies with the given status and
// body and captures the last request body.
func server(t *testing.T, status int, body string, lastBody *[]byte, lastHeader *http.Header) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if lastBody != nil {
			*lastBody = b
		}
		if lastHeader != nil {
			*lastHeader = r.Header.Clone()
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
	cfg := Config{APIKey: "k", BaseURL: srv.URL, Model: "claude-test"}
	if extra != nil {
		extra(&cfg)
	}
	return New(cfg)
}

func collect(t *testing.T, c *Client, req *model.Request) (*schema.Message, []model.StreamEvent) {
	t.Helper()
	st, err := c.Stream(context.Background(), req)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var deltas []model.StreamEvent
	msg, err := model.Collect(st, func(e model.StreamEvent) {
		deltas = append(deltas, e)
	})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	return msg, deltas
}

const textSSE = `event: message_start
data: {"type":"message_start","message":{"id":"msg_1","model":"claude-test","role":"assistant","usage":{"input_tokens":25,"output_tokens":1,"cache_read_input_tokens":7,"cache_creation_input_tokens":3}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":11}}

event: message_stop
data: {"type":"message_stop"}

`

func TestPlainText(t *testing.T) {
	srv := server(t, 200, textSSE, nil, nil)
	c := clientFor(srv, nil)
	msg, deltas := collect(t, c, &model.Request{
		System:   "sys",
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}},
	})
	if len(deltas) != 2 || deltas[0].Delta != "Hello" || deltas[1].Delta != " world" {
		t.Fatalf("deltas = %+v", deltas)
	}
	if msg.ID != "msg_1" || msg.Model != "claude-test" {
		t.Fatalf("msg = %+v", msg)
	}
	if len(msg.Content) != 1 || msg.Content[0].Text != "Hello world" {
		t.Fatalf("content = %+v", msg.Content)
	}
	if msg.StopReason != schema.StopEndTurn {
		t.Fatalf("stop = %q", msg.StopReason)
	}
	if msg.Usage == nil || !msg.Usage.Known {
		t.Fatal("usage missing")
	}
	if msg.Usage.InputTokens != 25 || msg.Usage.OutputTokens != 11 ||
		msg.Usage.CacheReadTokens != 7 || msg.Usage.CacheWriteTokens != 3 {
		t.Fatalf("usage = %+v", msg.Usage)
	}
}

const toolSSE = `event: message_start
data: {"type":"message_start","message":{"id":"msg_2","model":"claude-test","role":"assistant","usage":{"input_tokens":10,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"call_1","name":"read_file"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"/tmp/x\"}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":20}}

event: message_stop
data: {"type":"message_stop"}

`

func TestToolCallSplitDeltas(t *testing.T) {
	srv := server(t, 200, toolSSE, nil, nil)
	c := clientFor(srv, nil)
	msg, deltas := collect(t, c, &model.Request{
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "go"}}}},
	})
	if msg.StopReason != schema.StopToolUse {
		t.Fatalf("stop = %q", msg.StopReason)
	}
	if len(msg.Content) != 1 {
		t.Fatalf("content = %+v", msg.Content)
	}
	b := msg.Content[0]
	if b.Type != schema.BlockToolUse || b.ToolCallID != "call_1" || b.ToolName != "read_file" {
		t.Fatalf("block = %+v", b)
	}
	var input map[string]string
	if err := json.Unmarshal(b.Input, &input); err != nil || input["path"] != "/tmp/x" {
		t.Fatalf("input = %s err=%v", b.Input, err)
	}
	// Expect a start delta plus two argument deltas.
	var nCall int
	for _, d := range deltas {
		if d.Type == model.EventToolCallDelta {
			nCall++
		}
	}
	if nCall != 3 {
		t.Fatalf("tool_call_delta count = %d", nCall)
	}
}

const thinkingSSE = `event: message_start
data: {"type":"message_start","message":{"id":"msg_3","model":"claude-test","role":"assistant","usage":{"input_tokens":5,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"ponder"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig_abc"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: content_block_start
data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"call_9","name":"bash"}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":1}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":9}}

event: message_stop
data: {"type":"message_stop"}

`

func TestThinkingSignatureRoundTrip(t *testing.T) {
	var lastBody []byte
	srv := server(t, 200, thinkingSSE, &lastBody, nil)
	c := clientFor(srv, nil)

	// Turn 1: model thinks and calls a tool.
	msg, _ := collect(t, c, &model.Request{
		Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}},
		Thinking: &model.Thinking{BudgetTokens: 1024},
	})
	if len(msg.Content) != 2 || msg.Content[0].Type != schema.BlockThinking {
		t.Fatalf("content = %+v", msg.Content)
	}
	if msg.Content[0].Thinking != "ponder" || msg.Content[0].Signature != "sig_abc" {
		t.Fatalf("thinking block = %+v", msg.Content[0])
	}

	// Turn 2: send the assistant message back; the thinking block must go
	// out verbatim with its signature, and the request must carry
	// thinking.enabled.
	followUp := &model.Request{
		Messages: []schema.Message{
			{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}},
			{Role: schema.RoleAssistant, Content: msg.Content},
			{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult,
				ToolCallID: "call_9",
				Content:    []schema.Block{{Type: schema.BlockText, Text: "ok"}}}}},
		},
		Thinking: &model.Thinking{BudgetTokens: 1024},
	}
	_, err := c.Stream(context.Background(), followUp)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var wire struct {
		Thinking struct {
			Type         string `json:"type"`
			BudgetTokens int    `json:"budget_tokens"`
		} `json:"thinking"`
		Messages []struct {
			Role    string            `json:"role"`
			Content []json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(lastBody, &wire); err != nil {
		t.Fatalf("body: %v", err)
	}
	if wire.Thinking.Type != "enabled" || wire.Thinking.BudgetTokens != 1024 {
		t.Fatalf("thinking = %+v", wire.Thinking)
	}
	// Assistant message is index 1.
	var blocks []struct {
		Type      string `json:"type"`
		Thinking  string `json:"thinking"`
		Signature string `json:"signature"`
		ID        string `json:"id"`
	}
	if err := json.Unmarshal(rawArray(wire.Messages[1].Content), &blocks); err != nil {
		t.Fatalf("assistant content: %v", err)
	}
	if len(blocks) != 2 || blocks[0].Type != "thinking" ||
		blocks[0].Thinking != "ponder" || blocks[0].Signature != "sig_abc" {
		t.Fatalf("assistant blocks = %+v", blocks)
	}
	// tool_result must be a block inside the following user message.
	var result []struct {
		Type      string `json:"type"`
		ToolUseID string `json:"tool_use_id"`
		Content   []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(rawArray(wire.Messages[2].Content), &result); err != nil {
		t.Fatalf("tool_result content: %v", err)
	}
	if len(result) != 1 || result[0].Type != "tool_result" ||
		result[0].ToolUseID != "call_9" || result[0].Content[0].Text != "ok" {
		t.Fatalf("tool_result = %+v", result)
	}
}

func rawArray(raw []json.RawMessage) json.RawMessage {
	b, _ := json.Marshal(raw)
	return b
}

func TestCacheControlPlacement(t *testing.T) {
	var lastBody []byte
	srv := server(t, 200, textSSE, &lastBody, nil)
	c := clientFor(srv, nil)
	req := &model.Request{
		System: "sys",
		Tools: []model.ToolDef{
			{Name: "a", InputSchema: json.RawMessage(`{"type":"object"}`)},
			{Name: "b", InputSchema: json.RawMessage(`{"type":"object"}`)},
		},
		Messages: []schema.Message{
			{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "one"}}},
			{Role: schema.RoleUser, Content: []schema.Block{
				{Type: schema.BlockText, Text: "two"},
				{Type: schema.BlockText, Text: "three"},
			}},
		},
	}
	if _, err := c.Stream(context.Background(), req); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var wire struct {
		System   []map[string]any `json:"system"`
		Tools    []map[string]any `json:"tools"`
		Messages []struct {
			Content []map[string]any `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(lastBody, &wire); err != nil {
		t.Fatalf("body: %v", err)
	}
	if len(wire.System) != 1 || wire.System[0]["cache_control"] == nil {
		t.Fatalf("system = %v", wire.System)
	}
	if wire.Tools[0]["cache_control"] != nil {
		t.Fatal("first tool should not have cache_control")
	}
	if wire.Tools[1]["cache_control"] == nil {
		t.Fatal("last tool missing cache_control")
	}
	lastMsg := wire.Messages[len(wire.Messages)-1]
	if lastMsg.Content[0]["cache_control"] != nil {
		t.Fatal("non-last block has cache_control")
	}
	if lastMsg.Content[1]["cache_control"] == nil {
		t.Fatal("last block missing cache_control")
	}
}

func TestCacheControlDisabled(t *testing.T) {
	var lastBody []byte
	srv := server(t, 200, textSSE, &lastBody, nil)
	c := clientFor(srv, func(cfg *Config) { cfg.DisableCache = true })
	req := &model.Request{
		System: "sys",
		Tools:  []model.ToolDef{{Name: "a", InputSchema: json.RawMessage(`{}`)}},
		Messages: []schema.Message{
			{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "one"}}},
		},
	}
	if _, err := c.Stream(context.Background(), req); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if strings.Contains(string(lastBody), "cache_control") {
		t.Fatalf("cache_control present: %s", lastBody)
	}
	// With caching off, system stays a plain string.
	var wire struct {
		System string `json:"system"`
	}
	if err := json.Unmarshal(lastBody, &wire); err != nil {
		t.Fatalf("body: %v", err)
	}
	if wire.System != "sys" {
		t.Fatalf("system = %v", wire.System)
	}
}

func TestHTTPErrorMapping(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       string
		header     map[string]string
		wantCode   schema.Code
		wantRetry  bool
		retryAfter time.Duration
	}{
		{"429", 429, `{"error":{"type":"rate_limit_error","message":"slow"}}`,
			map[string]string{"Retry-After": "3"}, schema.CodeRateLimited, true, 3 * time.Second},
		{"500", 500, `{"error":{"type":"api_error","message":"oops"}}`,
			nil, schema.CodeProviderUnavailable, true, 0},
		{"529", 529, `{"error":{"type":"overloaded_error","message":"busy"}}`,
			nil, schema.CodeProviderUnavailable, true, 0},
		{"401", 401, `{"error":{"type":"authentication_error","message":"bad key"}}`,
			nil, schema.CodePolicyDenied, false, 0},
		{"403", 403, `{"error":{"message":"denied"}}`,
			nil, schema.CodePolicyDenied, false, 0},
		{"400 invalid", 400, `{"error":{"message":"bad field"}}`,
			nil, schema.CodeInvalidInput, false, 0},
		{"400 context", 400, `{"error":{"type":"invalid_request_error","message":"prompt is too long: 999 tokens > 200 maximum"}}`,
			nil, schema.CodeContextOverflow, false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tt.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			}))
			defer srv.Close()
			c := clientFor(srv, nil)
			_, err := c.Stream(context.Background(), &model.Request{
				Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "x"}}}},
			})
			if err == nil {
				t.Fatal("expected error")
			}
			var se *schema.Error
			if !errors.As(err, &se) {
				t.Fatalf("err = %T %v", err, err)
			}
			if se.Code != tt.wantCode {
				t.Fatalf("code = %v want %v", se.Code, tt.wantCode)
			}
			if se.Retryable != tt.wantRetry {
				t.Fatalf("retryable = %v want %v", se.Retryable, tt.wantRetry)
			}
			if tt.retryAfter > 0 {
				got, ok := se.Details["retry_after"].(time.Duration)
				if !ok || got != tt.retryAfter {
					t.Fatalf("retry_after = %v", se.Details["retry_after"])
				}
			}
		})
	}
}

func TestTruncatedStream(t *testing.T) {
	// Stream cut mid tool-args, no message_stop: retryable error, no
	// message_done, partial data discarded.
	truncated := `event: message_start
data: {"type":"message_start","message":{"id":"msg_t","model":"claude-test","role":"assistant","usage":{"input_tokens":4,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"c1","name":"bash"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"cmd\":\"ec"}}

`
	srv := server(t, 200, truncated, nil, nil)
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

func TestHeadersAndToolChoice(t *testing.T) {
	var lastBody []byte
	var lastHeader http.Header
	srv := server(t, 200, textSSE, &lastBody, &lastHeader)
	c := clientFor(srv, nil)
	_, err := c.Stream(context.Background(), &model.Request{
		ToolChoice: "required",
		Thinking:   &model.Thinking{BudgetTokens: 512},
		Messages:   []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "x"}}}},
	})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if lastHeader.Get("anthropic-version") != apiVersion {
		t.Fatalf("version header = %q", lastHeader.Get("anthropic-version"))
	}
	if lastHeader.Get("x-api-key") != "k" {
		t.Fatal("missing api key header")
	}
	var wire struct {
		ToolChoice struct {
			Type string `json:"type"`
		} `json:"tool_choice"`
		Stream bool `json:"stream"`
	}
	if err := json.Unmarshal(lastBody, &wire); err != nil {
		t.Fatalf("body: %v", err)
	}
	if wire.ToolChoice.Type != "any" {
		t.Fatalf("tool_choice = %+v", wire.ToolChoice)
	}
	if !wire.Stream {
		t.Fatal("stream flag missing")
	}
}

func TestImageBlocksEncodeAsBase64OrURLSources(t *testing.T) {
	var last []byte
	srv := server(t, 200, textSSE, &last, nil)
	c := clientFor(srv, nil)
	gif := []byte("GIF89afake")
	collect(t, c, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockImage, MediaType: "image/gif", Data: gif},
		{Type: schema.BlockImage, URL: "https://example.com/x.png"},
		{Type: schema.BlockText, Text: "描述一下"},
	}}}})
	var wire struct {
		Messages []struct {
			Content []struct {
				Type   string `json:"type"`
				Source struct {
					Type      string `json:"type"`
					MediaType string `json:"media_type"`
					Data      string `json:"data"`
					URL       string `json:"url"`
				} `json:"source"`
			} `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(last, &wire); err != nil {
		t.Fatal(err)
	}
	parts := wire.Messages[0].Content
	if len(parts) != 3 || parts[0].Type != "image" || parts[0].Source.Type != "base64" || parts[0].Source.MediaType != "image/gif" || parts[0].Source.Data != base64.StdEncoding.EncodeToString(gif) {
		t.Fatalf("base64 source: %+v", parts)
	}
	if parts[1].Source.Type != "url" || parts[1].Source.URL != "https://example.com/x.png" {
		t.Fatalf("url source: %+v", parts[1])
	}
}

// A user message mixing a tool_result with a trailing text block
// (the stall-signal shape) serializes inside one user message.
func TestMixedToolResultText(t *testing.T) {
	var last []byte
	var hdr http.Header
	srv := server(t, 200, textSSE, &last, &hdr)
	defer srv.Close()
	c := clientFor(srv, nil)
	msg := schema.Message{Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockToolResult, ToolCallID: "toolu_1",
			Content: []schema.Block{{Type: schema.BlockText, Text: "out"}}},
		{Type: schema.BlockText, Text: "[threads3] nudge"},
	}}
	collect(t, c, &model.Request{Messages: []schema.Message{msg}})
	var body struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(last, &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Messages) != 1 || body.Messages[0].Role != "user" {
		t.Fatalf("wire: %+v", body.Messages)
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(body.Messages[0].Content, &blocks); err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 2 || blocks[0].Type != "tool_result" || blocks[1].Type != "text" {
		t.Fatalf("blocks: %+v", blocks)
	}
}

func TestDocumentBlocksEncodeAsPDFSources(t *testing.T) {
	var last []byte
	srv := server(t, 200, textSSE, &last, nil)
	c := clientFor(srv, nil)
	pdf := []byte("%PDF-1.7 fake")
	collect(t, c, &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{
		{Type: schema.BlockDocument, MediaType: "application/pdf", Data: pdf, Name: "report.pdf"},
		{Type: schema.BlockText, Text: "总结"},
	}}}})
	var wire struct {
		Messages []struct {
			Content []struct {
				Type   string `json:"type"`
				Title  string `json:"title"`
				Source struct {
					Type, MediaType, Data string
				} `json:"source"`
			} `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(last, &wire); err != nil {
		t.Fatal(err)
	}
	p := wire.Messages[0].Content[0]
	if p.Type != "document" || p.Title != "report.pdf" || p.Source.Data != base64.StdEncoding.EncodeToString(pdf) {
		t.Fatalf("document part: %s", last)
	}
	if !c.Capabilities().Documents {
		t.Fatal("anthropic declares documents")
	}
}

// Sampling and stop sequences reach the wire; thinking by effort gets a
// real budget (≥1024, below max_tokens) and no custom sampling.
func TestSamplingAndThinkingEffort(t *testing.T) {
	temp, topP := 0.2, 0.8
	c := &Client{cfg: Config{Model: "m", MaxOutputTokens: 4096}}
	msgs := []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}
	b, _ := c.buildRequest(&model.Request{Messages: msgs, Temperature: &temp, TopP: &topP, Stop: []string{"END"}})
	if s := string(b); !strings.Contains(s, `"temperature":0.2`) || strings.Contains(s, "top_p") || !strings.Contains(s, `"stop_sequences":["END"]`) {
		t.Fatalf("sampling: %s", s)
	}
	b, _ = c.buildRequest(&model.Request{Messages: msgs, TopP: &topP})
	if !strings.Contains(string(b), `"top_p":0.8`) {
		t.Fatalf("top_p alone: %s", b)
	}
	b, _ = c.buildRequest(&model.Request{Messages: msgs, Temperature: &temp, Thinking: &model.Thinking{Effort: "medium"}})
	var w struct {
		MaxTokens   int      `json:"max_tokens"`
		Temperature *float64 `json:"temperature"`
		Thinking    struct {
			BudgetTokens int `json:"budget_tokens"`
		} `json:"thinking"`
	}
	_ = json.Unmarshal(b, &w)
	if w.Thinking.BudgetTokens != 8192 || w.MaxTokens <= 8192 || w.Temperature != nil {
		t.Fatalf("thinking: %s", b)
	}
}

func TestCacheOption(t *testing.T) {
	for _, c := range []struct{ opt, want, absent string }{{`"off"`, "", "cache_control"}, {`"1h"`, `"ttl":"1h"`, ""}} {
		var lastBody []byte
		srv := server(t, 200, textSSE, &lastBody, nil)
		cl := clientFor(srv, nil)
		req := &model.Request{System: "sys", Options: map[string]json.RawMessage{"anthropic.cache": json.RawMessage(c.opt)},
			Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "one"}}}}}
		if _, err := cl.Stream(context.Background(), req); err != nil {
			t.Fatal(err)
		}
		body := string(lastBody)
		if (c.want != "" && !strings.Contains(body, c.want)) || (c.absent != "" && strings.Contains(body, c.absent)) || strings.Contains(body, "anthropic.cache") {
			t.Fatalf("option %s: body %s", c.opt, body)
		}
	}
}
