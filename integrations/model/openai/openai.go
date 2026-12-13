// Package openai adapts the OpenAI Chat Completions streaming API — and
// compatible services such as DeepSeek — to the model.Model interface
// using only net/http.
package openai

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/threads3/threads3/i18n"
	"io"
	"net/http"
	"sort"
	"time"

	"github.com/threads3/threads3/internal/apierr"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/sse"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Config configures a Chat Completions client.
type Config struct {
	APIKey  string
	BaseURL string // defaults to https://api.openai.com/v1
	Model   string
	// HTTPClient defaults to http.DefaultClient.
	HTTPClient *http.Client
	// Organization sets the OpenAI-Organization header when non-empty.
	Organization string
	// ProviderName labels Info().Provider; defaults to "openai". Set it to
	// e.g. "deepseek" when pointing BaseURL at a compatible service.
	ProviderName string
	// Documents: the endpoint accepts PDF "file" content parts (OpenAI,
	// OpenRouter); otherwise a document becomes a short text note.
	Documents bool
	// Audio: the endpoint accepts input_audio parts (wav / mp3; OpenAI's
	// audio models); otherwise audio becomes a note. Video is never sent
	// (Chat Completions has no video input).
	Audio bool
	// StructuredOutput: the endpoint accepts response_format json_schema
	// (OpenAI; many compatible providers do not — off by default).
	StructuredOutput bool
	// API selects the wire protocol: "chat" (default) is Chat
	// Completions; "responses" is the Responses API.
	API string
	// SendReasoningContent sends assistant thinking blocks back as a
	// reasoning_content string field on the assistant message. DeepSeek's
	// thinking mode requires it when tool calls are present; standard
	// OpenAI endpoints ignore or reject it, so it is off by default.
	SendReasoningContent bool
	// MaxContext is the model's context window size, reported via
	// Capabilities().MaxContext; defaults to 128000.
	MaxContext int
	// Headers are extra HTTP headers sent on every request (e.g.
	// OpenRouter's recommended HTTP-Referer / X-Title).
	Headers map[string]string
	// Auth, when set, authorizes every request instead of the
	// "Authorization: Bearer APIKey" header (Azure api-key / Entra ID).
	Auth model.Authorizer
}

// post sends body to BaseURL+path with the client's credentials and
// headers (both wire protocols).
func (c *Client) post(ctx context.Context, path string, body []byte) (*http.Response, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.BaseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "build request")
	}
	httpReq.Header.Set("content-type", "application/json")
	if c.cfg.Organization != "" {
		httpReq.Header.Set("openai-organization", c.cfg.Organization)
	}
	for k, v := range c.cfg.Headers {
		httpReq.Header.Set(k, v)
	}
	switch {
	case c.cfg.Auth != nil:
		if err := c.cfg.Auth.Authorize(ctx, httpReq, body); err != nil {
			return nil, schema.Wrap(err, schema.CodeUnauthorized, "authorize request")
		}
	case c.cfg.APIKey != "":
		httpReq.Header.Set("authorization", "Bearer "+c.cfg.APIKey)
	}
	resp, err := model.CaptureDo(ctx, c.cfg.HTTPClient, httpReq, body)
	if err != nil {
		return nil, apierr.NetError(err)
	}
	return resp, nil
}

// Client is a model.Model backed by Chat Completions.
type Client struct {
	cfg Config
}

// New returns a Client for cfg.
func New(cfg Config) *Client {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.openai.com/v1"
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	if cfg.ProviderName == "" {
		cfg.ProviderName = "openai"
	}
	if cfg.MaxContext <= 0 {
		cfg.MaxContext = 128000
	}
	return &Client{cfg: cfg}
}

// Info returns the provider and model name.
func (c *Client) Info() model.Info {
	return model.Info{Provider: c.cfg.ProviderName, Model: c.cfg.Model}
}

// Capabilities reports the feature set of a chat-completions model.
func (c *Client) Capabilities() model.Capabilities {
	return model.Capabilities{
		Tools:         true,
		ParallelTools: true,
		Thinking:      true, // reasoning_effort / reasoning_content
		Images:        true,
		Documents:     c.cfg.Documents,
		Audio:         c.cfg.Audio,
		MaxContext:    c.cfg.MaxContext,

		StructuredOutput: c.cfg.StructuredOutput,
	}
}

// Stream issues a streaming request and returns the event stream.
func (c *Client) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	switch c.cfg.API {
	case "responses":
		return c.streamResponses(ctx, req)
	case "", "chat":
	default:
		return nil, schema.Errorf(schema.CodeInvalidInput,
			"unknown API %q (want chat|responses)", c.cfg.API)
	}
	req = model.ConvertRequest(req, model.WireOpenAIChat)
	body, err := c.buildRequest(req)
	if err != nil {
		return nil, err
	}
	resp, err := c.post(ctx, "/chat/completions", body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return nil, apierr.FromResponse(resp, b)
	}
	return newStream(ctx, resp.Body, c.cfg.Model), nil
}

// --- request mapping -----------------------------------------------------

type chatRequest struct {
	Model           string           `json:"model"`
	Messages        []map[string]any `json:"messages"`
	Tools           []map[string]any `json:"tools,omitempty"`
	ToolChoice      any              `json:"tool_choice,omitempty"`
	MaxTokens       int              `json:"max_tokens,omitempty"`
	MaxCompTokens   int              `json:"max_completion_tokens,omitempty"`
	Temperature     *float64         `json:"temperature,omitempty"`
	TopP            *float64         `json:"top_p,omitempty"`
	Stop            []string         `json:"stop,omitempty"`
	ReasoningEffort string           `json:"reasoning_effort,omitempty"`
	Stream          bool             `json:"stream"`
	StreamOptions   *streamOptions   `json:"stream_options,omitempty"`
	ResponseFormat  map[string]any   `json:"response_format,omitempty"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

func (c *Client) buildRequest(req *model.Request) ([]byte, error) {
	if c.cfg.Model == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "model not set")
	}
	cr := chatRequest{
		Model:         c.cfg.Model,
		Stream:        true,
		StreamOptions: &streamOptions{IncludeUsage: true},
		Temperature:   req.Temperature,
		TopP:          req.TopP,
		Stop:          req.Stop,
	}
	if req.System != "" {
		cr.Messages = append(cr.Messages, map[string]any{
			"role": "system", "content": req.System})
	}
	for _, m := range req.Messages {
		cr.Messages = append(cr.Messages, c.mapMessage(m)...)
	}
	for _, t := range req.Tools {
		params := t.InputSchema
		if len(params) == 0 {
			params = json.RawMessage(`{"type":"object"}`)
		}
		cr.Tools = append(cr.Tools, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        t.Name,
				"description": t.Description,
				"parameters":  params,
			},
		})
	}
	if rf := req.ResponseFormat; rf != nil && c.cfg.StructuredOutput {
		cr.ResponseFormat = map[string]any{"type": "json_schema",
			"json_schema": map[string]any{"name": rf.Name, "schema": rf.Schema}}
	}
	switch req.ToolChoice {
	case "":
	case "auto", "none", "required":
		cr.ToolChoice = req.ToolChoice
	default:
		cr.ToolChoice = map[string]any{
			"type":     "function",
			"function": map[string]any{"name": req.ToolChoice},
		}
	}
	if req.Thinking != nil {
		cr.ReasoningEffort = req.Thinking.Effort
		// reasoning models refuse custom sampling
		cr.Temperature, cr.TopP = nil, nil
	}
	// Reasoning-model endpoints reject max_tokens in favour of
	// max_completion_tokens.
	if req.MaxOutputTokens > 0 {
		if req.Thinking != nil {
			cr.MaxCompTokens = req.MaxOutputTokens
		} else {
			cr.MaxTokens = req.MaxOutputTokens
		}
	}
	return json.Marshal(cr)
}

// mapMessage converts one schema.Message into one or more chat messages:
// tool_result blocks become standalone role:tool messages, tool_use blocks
// on assistant messages become tool_calls, and thinking blocks are dropped
// unless SendReasoningContent is set.
func (c *Client) mapMessage(m schema.Message) []map[string]any {
	if m.Role == schema.RoleAssistant {
		return c.mapAssistantMessage(m)
	}
	return c.mapUserMessage(m)
}

// mapUserMessage emits every role:tool message first, in block order, then
// a single user message holding the remaining parts: Chat Completions
// requires tool messages to immediately follow the assistant tool_calls
// message.
func (c *Client) mapUserMessage(m schema.Message) []map[string]any {
	var out []map[string]any
	var parts []map[string]any
	for _, b := range m.Content {
		if b.Type == schema.BlockToolResult {
			out = append(out, map[string]any{
				"role":         "tool",
				"tool_call_id": b.ToolCallID,
				"content":      flattenContent(b.Content),
			})
			for _, sub := range b.Content {
				if sub.IsMedia() {
					if p := c.contentPart(sub); p != nil {
						parts = append(parts, p)
					}
				}
			}
			continue
		}
		if p := c.contentPart(b); p != nil {
			parts = append(parts, p)
		}
	}
	if len(parts) > 0 {
		out = append(out, map[string]any{"role": "user", "content": parts})
	}
	return out
}

func (c *Client) mapAssistantMessage(m schema.Message) []map[string]any {
	var text, reasoning bytes.Buffer
	var calls []map[string]any
	for _, b := range m.Content {
		switch b.Type {
		case schema.BlockText:
			text.WriteString(b.Text)
		case schema.BlockThinking:
			if c.cfg.SendReasoningContent {
				reasoning.WriteString(b.Thinking)
			}
		case schema.BlockToolUse:
			args := string(b.Input)
			if args == "" {
				args = "{}"
			}
			calls = append(calls, map[string]any{
				"id":   b.ToolCallID,
				"type": "function",
				"function": map[string]any{
					"name":      b.ToolName,
					"arguments": args,
				},
			})
		default:
			// redacted_thinking/images on assistant messages are not
			// accepted by Chat Completions; drop them.
		}
	}
	msg := map[string]any{"role": "assistant"}
	if text.Len() > 0 {
		msg["content"] = text.String()
	} else {
		msg["content"] = nil
	}
	// DeepSeek-compatible thinking endpoints reject a replayed tool-call turn
	// when reasoning_content is absent altogether. Cross-provider failover can
	// legitimately have no captured reasoning for that turn (the primary model
	// may not emit thinking, or may emit it under another provider's wire
	// contract), so send the field with an empty string rather than omitting
	// it. The endpoint accepts an empty value; omitting it is the protocol
	// error. Providers whose presets disable SendReasoningContent are
	// unaffected because the field is still never sent for them.
	if reasoning.Len() > 0 || (c.cfg.SendReasoningContent && len(calls) > 0) {
		msg["reasoning_content"] = reasoning.String()
	}
	if len(calls) > 0 {
		msg["tool_calls"] = calls
	}
	return []map[string]any{msg}
}

// contentPart converts a user-side block into a chat content part.
func (c *Client) contentPart(b schema.Block) map[string]any {
	switch b.Type {
	case schema.BlockDocument:
		if !c.cfg.Documents {
			return map[string]any{"type": "text", "text": documentNote(b)}
		}
		name := b.Name
		if name == "" {
			name = "document.pdf"
		}
		return map[string]any{"type": "file", "file": map[string]any{"filename": name,
			"file_data": "data:" + b.MediaType + ";base64," + base64.StdEncoding.EncodeToString(b.Data)}}
	case schema.BlockAudio:
		format := map[string]string{"audio/wav": "wav", "audio/x-wav": "wav", "audio/mpeg": "mp3", "audio/mp3": "mp3"}[b.MediaType]
		if !c.cfg.Audio || format == "" {
			return map[string]any{"type": "text", "text": b.Omitted()}
		}
		return map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": base64.StdEncoding.EncodeToString(b.Data), "format": format}}
	case schema.BlockVideo:
		return map[string]any{"type": "text", "text": b.Omitted()}
	case schema.BlockText:
		return map[string]any{"type": "text", "text": b.Text}
	case schema.BlockImage:
		url := b.URL
		if url == "" && len(b.Data) > 0 {
			url = "data:" + b.MediaType + ";base64," +
				base64.StdEncoding.EncodeToString(b.Data)
		}
		return map[string]any{"type": "image_url",
			"image_url": map[string]any{"url": url}}
	default:
		return nil
	}
}

// documentNote stands in for a document the endpoint cannot take.
func documentNote(b schema.Block) string {
	return i18n.Sprintf("[document %s (%s, %d bytes) not sent: this model does not take file input]", b.Name, b.MediaType, len(b.Data))
}

// flattenContent renders tool_result content blocks as plain text for a
// role:tool message.
func flattenContent(blocks []schema.Block) string {
	var buf bytes.Buffer
	for _, b := range blocks {
		switch {
		case b.Text != "":
			buf.WriteString(b.Text)
		case b.Type == schema.BlockDocument, b.Type == schema.BlockAudio:
			fmt.Fprintf(&buf, "[%s %s, %d bytes — attached below]", b.Type, b.Name, len(b.Data))
		case b.Type == schema.BlockVideo:
			buf.WriteString(b.Omitted())
		case b.Type == schema.BlockImage:
			if b.URL != "" {
				fmt.Fprintf(&buf, "[image %s]", b.URL)
			} else {
				fmt.Fprintf(&buf, "[image %s, %d bytes]", b.MediaType, len(b.Data))
			}
		}
	}
	return buf.String()
}

// --- response streaming --------------------------------------------------

type chunkUsage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	PromptDetails    *struct {
		CachedTokens int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	CompletionDetails *struct {
		ReasoningTokens int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

type chunkToolCall struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type chunkDelta struct {
	Role    string `json:"role"`
	Content string `json:"content"`
	// DeepSeek sends reasoning_content; OpenRouter sends reasoning.
	// Both map to thinking deltas.
	ReasoningContent string          `json:"reasoning_content"`
	Reasoning        string          `json:"reasoning"`
	ToolCalls        []chunkToolCall `json:"tool_calls"`
}

type chunkChoice struct {
	Index        int        `json:"index"`
	Delta        chunkDelta `json:"delta"`
	FinishReason string     `json:"finish_reason"`
}

type chunk struct {
	ID      string        `json:"id"`
	Model   string        `json:"model"`
	Created int64         `json:"created"`
	Choices []chunkChoice `json:"choices"`
	Usage   *chunkUsage   `json:"usage"`
}

// toolAcc accumulates one streamed tool call.
type toolAcc struct {
	id    string
	name  string
	args  bytes.Buffer
	block int // content block index assigned to this call
}

type stream struct {
	ctx  context.Context
	body io.Closer
	rd   *sse.Reader

	queue []model.StreamEvent

	msg      *schema.Message
	usage    *schema.Usage
	thinking bytes.Buffer
	hasThink bool
	text     bytes.Buffer
	hasText  bool
	tools    map[int]*toolAcc // by tool_calls index
	finish   string
	sawDone  bool
	done     bool
	err      error
}

func newStream(ctx context.Context, body io.ReadCloser, fallbackModel string) *stream {
	return &stream{
		ctx:   ctx,
		body:  body,
		rd:    sse.NewReader(body),
		msg:   &schema.Message{Role: schema.RoleAssistant, Model: fallbackModel},
		tools: map[int]*toolAcc{},
	}
}

// Close releases the response body.
func (s *stream) Close() error { return s.body.Close() }

// Recv returns the next stream event.
func (s *stream) Recv() (model.StreamEvent, error) {
	for {
		if len(s.queue) > 0 {
			ev := s.queue[0]
			s.queue = s.queue[1:]
			return ev, nil
		}
		if s.err != nil {
			return model.StreamEvent{}, s.err
		}
		if s.done {
			return model.StreamEvent{}, io.EOF
		}
		ev, err := s.rd.Next()
		if err != nil {
			if err == io.EOF {
				s.err = schema.Errorf(schema.CodeProviderUnavailable,
					"stream ended without [DONE]")
				return model.StreamEvent{}, s.err
			}
			s.err = apierr.NetError(err)
			return model.StreamEvent{}, s.err
		}
		if cerr := s.ctx.Err(); cerr != nil {
			s.err = apierr.NetError(cerr)
			return model.StreamEvent{}, s.err
		}
		if s.handle(ev) {
			if s.err != nil {
				return model.StreamEvent{}, s.err
			}
			s.done = true
			return model.StreamEvent{Type: model.EventMessageDone, Message: s.msg}, nil
		}
		if s.err != nil {
			return model.StreamEvent{}, s.err
		}
	}
}

// handle processes one SSE event. It returns true when the terminal
// message_done event is ready.
func (s *stream) handle(ev sse.Event) bool {
	data := ev.Data
	if data == "[DONE]" {
		s.sawDone = true
		return s.finalize()
	}
	var ch chunk
	if err := json.Unmarshal([]byte(data), &ch); err != nil {
		s.err = schema.Wrap(err, schema.CodeInvalidOutput, "bad stream chunk")
		return false
	}
	if ch.ID != "" {
		s.msg.ID = ch.ID
	}
	if ch.Model != "" {
		s.msg.Model = ch.Model
	}
	if ch.Created > 0 {
		s.msg.CreatedAt = time.Unix(ch.Created, 0)
	}
	if ch.Usage != nil {
		s.usage = usageFromChunk(ch.Usage)
	}
	for _, c := range ch.Choices {
		s.onDelta(c.Delta)
		if c.FinishReason != "" {
			s.finish = mapFinishReason(c.FinishReason)
		}
	}
	return false
}

func (s *stream) onDelta(d chunkDelta) {
	rc := d.ReasoningContent
	if rc == "" {
		rc = d.Reasoning
	}
	if rc != "" {
		s.hasThink = true
		s.thinking.WriteString(rc)
		s.queue = append(s.queue, model.StreamEvent{
			Type: model.EventThinkingDelta, Index: 0, Delta: rc})
	}
	if d.Content != "" {
		s.hasText = true
		s.text.WriteString(d.Content)
		s.queue = append(s.queue, model.StreamEvent{
			Type: model.EventTextDelta, Index: s.textBlockIndex(), Delta: d.Content})
	}
	for _, tc := range d.ToolCalls {
		acc, ok := s.tools[tc.Index]
		if !ok {
			acc = &toolAcc{block: s.nextBlockIndex()}
			s.tools[tc.Index] = acc
		}
		if tc.ID != "" {
			acc.id = tc.ID
		}
		if tc.Function.Name != "" {
			acc.name = tc.Function.Name
		}
		acc.args.WriteString(tc.Function.Arguments)
		s.queue = append(s.queue, model.StreamEvent{
			Type:       model.EventToolCallDelta,
			Index:      acc.block,
			ToolCallID: acc.id,
			ToolName:   acc.name,
			Delta:      tc.Function.Arguments,
		})
	}
}

// textBlockIndex returns the content index of the text block: 1 when a
// thinking block precedes it, else 0.
func (s *stream) textBlockIndex() int {
	if s.hasThink {
		return 1
	}
	return 0
}

// nextBlockIndex assigns the next content index after the thinking/text
// prefix and any tool blocks already allocated.
func (s *stream) nextBlockIndex() int {
	idx := s.textBlockIndex()
	if s.hasText {
		idx++
	}
	return idx + len(s.tools)
}

// finalize validates stream completeness and assembles the message.
func (s *stream) finalize() bool {
	if !s.sawDone || s.finish == "" {
		s.err = schema.Errorf(schema.CodeProviderUnavailable,
			"stream ended without finish_reason")
		return true
	}
	blocks := make([]schema.Block, 0, len(s.tools)+2)
	if s.hasThink {
		blocks = append(blocks, schema.Block{
			Type: schema.BlockThinking, Thinking: s.thinking.String()})
	}
	if s.hasText {
		blocks = append(blocks, schema.Block{
			Type: schema.BlockText, Text: s.text.String()})
	}
	idxs := make([]int, 0, len(s.tools))
	for i := range s.tools {
		idxs = append(idxs, i)
	}
	sort.Ints(idxs)
	for _, i := range idxs {
		acc := s.tools[i]
		raw := acc.args.Bytes()
		if len(raw) == 0 {
			raw = []byte("{}")
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			s.err = schema.Wrap(err, schema.CodeInvalidOutput,
				"tool_call arguments are not valid JSON: %s",
				clip.Bytes(string(raw), 200))
			return true
		}
		blocks = append(blocks, schema.Block{
			Type:       schema.BlockToolUse,
			ToolCallID: acc.id,
			ToolName:   acc.name,
			Input:      json.RawMessage(raw),
		})
	}
	s.msg.Content = blocks
	model.TagMessageThinking(s.msg, model.WireOpenAIChat)
	s.msg.StopReason = s.finish
	if s.usage != nil {
		s.msg.Usage = s.usage
	} else {
		// Compatible providers may omit the usage chunk.
		s.msg.Usage = &schema.Usage{Known: false}
	}
	if s.msg.CreatedAt.IsZero() {
		s.msg.CreatedAt = time.Now()
	}
	return true
}

func usageFromChunk(u *chunkUsage) *schema.Usage {
	out := &schema.Usage{
		OutputTokens: u.CompletionTokens,
		Known:        true,
	}
	if u.PromptDetails != nil {
		out.CacheReadTokens = u.PromptDetails.CachedTokens
	}
	// OpenAI's prompt_tokens includes cached input. Normalize to the same
	// shape as the other adapters: InputTokens is uncached input, with
	// cached input reported only in CacheReadTokens.
	out.InputTokens = u.PromptTokens - out.CacheReadTokens
	if out.InputTokens < 0 {
		out.InputTokens = 0
	}
	if u.CompletionDetails != nil {
		out.ReasoningTokens = u.CompletionDetails.ReasoningTokens
	}
	return out
}

func mapFinishReason(r string) string {
	switch r {
	case "stop":
		return schema.StopEndTurn
	case "tool_calls":
		return schema.StopToolUse
	case "length":
		return schema.StopMaxTokens
	case "content_filter":
		return schema.StopRefusal
	default:
		return r
	}
}
