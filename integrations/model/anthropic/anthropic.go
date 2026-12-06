// Package anthropic adapts Anthropic's Messages API (streaming, SSE) to
// the model.Model interface using only net/http.
package anthropic

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/threads3/threads3/internal/apierr"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/sse"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// apiVersion is the anthropic-version header value required by the API.
const apiVersion = "2023-06-01"

// defaultMaxTokens is used when neither the request nor the Config sets a
// max output token count; the Messages API requires the field.
const defaultMaxTokens = 8192

// Reasoning effort → thinking budget (effort-only requests, e.g. the
// platform's 思考强度); the API's minimum budget is 1024 tokens.
var effortBudget = map[string]int{"low": 2048, "medium": 8192, "high": 16384}

const minThinkingBudget = 1024

// Config configures an Anthropic Messages API client.
type Config struct {
	APIKey     string
	BaseURL    string       // defaults to https://api.anthropic.com
	Model      string       // e.g. "claude-sonnet-4-5"
	HTTPClient *http.Client // defaults to http.DefaultClient
	// DisableCache turns off automatic prompt-cache breakpoints. When false,
	// cache_control {type: ephemeral} is set on the system block, the last
	// tool and the last content block of the last message.
	DisableCache bool
	// MaxOutputTokens is the default max_tokens when Request leaves it zero.
	MaxOutputTokens int
	// MaxContext is the model's context window size, reported via
	// Capabilities().MaxContext; defaults to 200000.
	MaxContext int
	// URL is the full streaming endpoint (default BaseURL+"/v1/messages"),
	// e.g. Vertex AI's …/publishers/anthropic/models/<model>:streamRawPredict.
	URL string
	// BodyVersion, when set, goes in the body as anthropic_version and the
	// model only in the URL (Vertex AI: "vertex-2023-10-16"); no
	// anthropic-version header is sent then.
	BodyVersion string
	// Auth, when set, authorizes requests instead of the x-api-key header.
	Auth model.Authorizer
	// ProviderName labels Info().Provider (default "anthropic").
	ProviderName string
}

// Client is a model.Model backed by the Messages API.
type Client struct {
	cfg Config
}

// New returns a Client for cfg.
func New(cfg Config) *Client {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.anthropic.com"
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	if cfg.MaxOutputTokens <= 0 {
		cfg.MaxOutputTokens = defaultMaxTokens
	}
	if cfg.MaxContext <= 0 {
		cfg.MaxContext = 200000
	}
	if cfg.URL == "" {
		cfg.URL = cfg.BaseURL + "/v1/messages"
	}
	if cfg.ProviderName == "" {
		cfg.ProviderName = "anthropic"
	}
	return &Client{cfg: cfg}
}

// Info returns the provider and model name.
func (c *Client) Info() model.Info {
	return model.Info{Provider: c.cfg.ProviderName, Model: c.cfg.Model}
}

// Capabilities reports Claude's feature set.
func (c *Client) Capabilities() model.Capabilities {
	return model.Capabilities{
		Tools:         true,
		ParallelTools: true,
		Thinking:      true,
		Images:        true,
		Documents:     true,
		MaxContext:    c.cfg.MaxContext,
	}
}

// Stream issues a streaming Messages API call and returns the event stream.
func (c *Client) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	req = model.ConvertRequest(req, model.WireAnthropic)
	body, err := c.buildRequest(req)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "build request")
	}
	httpReq.Header.Set("content-type", "application/json")
	if c.cfg.BodyVersion == "" {
		httpReq.Header.Set("anthropic-version", apiVersion)
	}
	if c.cfg.Auth != nil {
		if err := c.cfg.Auth.Authorize(ctx, httpReq, body); err != nil {
			return nil, schema.Wrap(err, schema.CodeUnauthorized, "authorize request")
		}
	} else {
		httpReq.Header.Set("x-api-key", c.cfg.APIKey)
	}

	resp, err := model.CaptureDo(ctx, c.cfg.HTTPClient, httpReq, body)
	if err != nil {
		return nil, apierr.NetError(err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return nil, apierr.FromResponse(resp, b)
	}
	return newStream(ctx, resp.Body), nil
}

// --- request mapping -----------------------------------------------------

type cacheControl struct {
	Type string `json:"type"`          // "ephemeral"
	TTL  string `json:"ttl,omitempty"` // "5m" (default) | "1h"
}

// cacheOption reads the request option "anthropic.cache": "off" turns the
// automatic breakpoints off for this request, "5m" / "1h" set their TTL.
func cacheOption(req *model.Request) (on bool, cc *cacheControl) {
	var v string
	if raw, ok := req.Options["anthropic.cache"]; ok {
		_ = json.Unmarshal(raw, &v)
	}
	switch v {
	case "off":
		return false, nil
	case "1h":
		return true, &cacheControl{Type: "ephemeral", TTL: "1h"}
	}
	return true, &cacheControl{Type: "ephemeral"}
}

type apiRequest struct {
	Model       string         `json:"model,omitempty"`
	Version     string         `json:"anthropic_version,omitempty"`
	System      any            `json:"system,omitempty"`
	Messages    []apiMessage   `json:"messages"`
	Tools       []apiTool      `json:"tools,omitempty"`
	ToolChoice  *apiToolChoice `json:"tool_choice,omitempty"`
	Thinking    *apiThinking   `json:"thinking,omitempty"`
	MaxTokens   int            `json:"max_tokens"`
	Temperature *float64       `json:"temperature,omitempty"`
	TopP        *float64       `json:"top_p,omitempty"`
	Stop        []string       `json:"stop_sequences,omitempty"`
	Stream      bool           `json:"stream"`
}

type apiMessage struct {
	Role    string           `json:"role"`
	Content []map[string]any `json:"content"`
}

type apiTool struct {
	Name         string          `json:"name"`
	Description  string          `json:"description,omitempty"`
	InputSchema  json.RawMessage `json:"input_schema"`
	CacheControl *cacheControl   `json:"cache_control,omitempty"`
}

type apiToolChoice struct {
	Type string `json:"type"`           // auto | any | none | tool
	Name string `json:"name,omitempty"` // for type=tool
}

type apiThinking struct {
	Type         string `json:"type"` // "enabled"
	BudgetTokens int    `json:"budget_tokens"`
}

func (c *Client) buildRequest(req *model.Request) ([]byte, error) {
	ar := apiRequest{
		Model:     c.cfg.Model,
		Messages:  make([]apiMessage, 0, len(req.Messages)),
		MaxTokens: req.MaxOutputTokens,
		Stream:    true,
	}
	if ar.MaxTokens <= 0 {
		ar.MaxTokens = c.cfg.MaxOutputTokens
	}
	if ar.Model == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "model not set")
	}
	cacheOn, ephemeral := cacheOption(req)
	cache := !c.cfg.DisableCache && cacheOn

	// System prompt: a plain string, or a single text block when a cache
	// breakpoint is needed.
	if req.System != "" {
		if cache {
			ar.System = []map[string]any{{
				"type":          "text",
				"text":          req.System,
				"cache_control": ephemeral,
			}}
		} else {
			ar.System = req.System
		}
	}

	for i, m := range req.Messages {
		am := apiMessage{Role: string(m.Role)}
		for _, b := range m.Content {
			// The API rejects empty text blocks.
			if b.Type == schema.BlockText && b.Text == "" {
				continue
			}
			am.Content = append(am.Content, mapBlock(b))
		}
		// Cache breakpoint on the last eligible content block of the last
		// message (thinking blocks cannot carry cache_control).
		if cache && i == len(req.Messages)-1 {
			for j := len(am.Content) - 1; j >= 0; j-- {
				t, _ := am.Content[j]["type"].(string)
				if t != "thinking" && t != "redacted_thinking" {
					am.Content[j]["cache_control"] = ephemeral
					break
				}
			}
		}
		ar.Messages = append(ar.Messages, am)
	}

	for i, t := range req.Tools {
		at := apiTool{Name: t.Name, Description: t.Description, InputSchema: t.InputSchema}
		if len(at.InputSchema) == 0 {
			at.InputSchema = json.RawMessage(`{"type":"object"}`)
		}
		if cache && i == len(req.Tools)-1 {
			at.CacheControl = ephemeral
		}
		ar.Tools = append(ar.Tools, at)
	}

	switch req.ToolChoice {
	case "":
	case "auto":
		ar.ToolChoice = &apiToolChoice{Type: "auto"}
	case "none":
		ar.ToolChoice = &apiToolChoice{Type: "none"}
	case "required":
		ar.ToolChoice = &apiToolChoice{Type: "any"}
	default:
		ar.ToolChoice = &apiToolChoice{Type: "tool", Name: req.ToolChoice}
	}

	ar.Stop = req.Stop
	if req.Thinking != nil {
		budget := req.Thinking.BudgetTokens
		if budget <= 0 {
			budget = effortBudget[req.Thinking.Effort]
		}
		if budget < minThinkingBudget {
			budget = minThinkingBudget
		}
		// max_tokens covers the thinking budget plus the answer
		if ar.MaxTokens <= budget {
			ar.MaxTokens = budget + c.cfg.MaxOutputTokens
		}
		ar.Thinking = &apiThinking{Type: "enabled", BudgetTokens: budget}
	} else {
		// extended thinking refuses custom sampling; without it Anthropic
		// takes one of temperature / top_p (temperature wins)
		ar.Temperature = req.Temperature
		if req.Temperature == nil {
			ar.TopP = req.TopP
		}
	}

	if c.cfg.BodyVersion != "" {
		ar.Model, ar.Version = "", c.cfg.BodyVersion
	}
	return json.Marshal(ar)
}

// mapBlock converts a schema.Block into the Messages API content shape.
// Thinking, redacted_thinking and tool_use blocks round-trip verbatim so
// signatures survive multi-turn requests.
func mapBlock(b schema.Block) map[string]any {
	switch b.Type {
	case schema.BlockText:
		return map[string]any{"type": "text", "text": b.Text}
	case schema.BlockImage:
		m := map[string]any{"type": "image"}
		if b.URL != "" {
			m["source"] = map[string]any{"type": "url", "url": b.URL}
		} else {
			m["source"] = map[string]any{
				"type":       "base64",
				"media_type": b.MediaType,
				"data":       base64.StdEncoding.EncodeToString(b.Data),
			}
		}
		return m
	case schema.BlockAudio, schema.BlockVideo:
		return map[string]any{"type": "text", "text": b.Omitted()}
	case schema.BlockDocument:
		m := map[string]any{"type": "document", "source": map[string]any{
			"type": "base64", "media_type": b.MediaType, "data": base64.StdEncoding.EncodeToString(b.Data)}}
		if b.Name != "" {
			m["title"] = b.Name
		}
		return m
	case schema.BlockThinking:
		return map[string]any{
			"type":      "thinking",
			"thinking":  b.Thinking,
			"signature": b.Signature,
		}
	case schema.BlockRedactedThinking:
		return map[string]any{"type": "redacted_thinking", "data": b.Redacted}
	case schema.BlockToolUse:
		in := b.Input
		if len(in) == 0 {
			in = json.RawMessage(`{}`)
		}
		return map[string]any{
			"type":  "tool_use",
			"id":    b.ToolCallID,
			"name":  b.ToolName,
			"input": in,
		}
	case schema.BlockToolResult:
		m := map[string]any{
			"type":        "tool_result",
			"tool_use_id": b.ToolCallID,
		}
		if b.IsError {
			m["is_error"] = true
		}
		// Omit content entirely when empty: null is not accepted.
		if len(b.Content) > 0 {
			var content []map[string]any
			for _, sub := range b.Content {
				content = append(content, mapBlock(sub))
			}
			m["content"] = content
		}
		return m
	default:
		// Unknown block: pass through as text so nothing is silently lost.
		return map[string]any{"type": "text", "text": b.Text}
	}
}

// --- response streaming --------------------------------------------------

type stream struct {
	ctx  context.Context
	body io.Closer
	rd   *sse.Reader

	queue []model.StreamEvent // buffered events ready for Recv

	msg    *schema.Message
	usage  *schema.Usage
	blocks []*schema.Block       // by content index
	jsonIn map[int]*bytes.Buffer // accumulated tool_use input per index

	finished bool // message_stop seen
	done     bool // message_done already delivered
	err      error
}

func newStream(ctx context.Context, body io.ReadCloser) *stream {
	return &stream{
		ctx:    ctx,
		body:   body,
		rd:     sse.NewReader(body),
		msg:    &schema.Message{Role: schema.RoleAssistant},
		jsonIn: map[int]*bytes.Buffer{},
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
				if s.finished {
					s.done = true
					return model.StreamEvent{}, io.EOF
				}
				s.err = schema.Errorf(schema.CodeProviderUnavailable,
					"stream ended without message_stop")
				return model.StreamEvent{}, s.err
			}
			s.err = apierr.NetError(err)
			return model.StreamEvent{}, s.err
		}
		if cerr := s.ctx.Err(); cerr != nil {
			s.err = apierr.NetError(cerr)
			return model.StreamEvent{}, s.err
		}
		s.handle(ev)
	}
}

// handle processes one SSE event, buffering resulting stream events.
func (s *stream) handle(ev sse.Event) {
	typ := ev.Event
	if typ == "" {
		typ = eventType(ev.Data)
	}
	switch typ {
	case "message_start":
		s.onMessageStart(ev.Data)
	case "content_block_start":
		s.onBlockStart(ev.Data)
	case "content_block_delta":
		s.onBlockDelta(ev.Data)
	case "content_block_stop":
		s.onBlockStop(ev.Data)
	case "message_delta":
		s.onMessageDelta(ev.Data)
	case "message_stop":
		s.onMessageStop()
	case "ping":
		// keepalive
	case "error":
		s.err = s.mapStreamError(ev.Data)
	}
}

func eventType(data string) string {
	var probe struct {
		Type string `json:"type"`
	}
	if json.Unmarshal([]byte(data), &probe) == nil {
		return probe.Type
	}
	return ""
}

func (s *stream) onMessageStart(data string) {
	var p struct {
		Message struct {
			ID    string `json:"id"`
			Model string `json:"model"`
			Usage struct {
				InputTokens         int64 `json:"input_tokens"`
				OutputTokens        int64 `json:"output_tokens"`
				CacheReadTokens     int64 `json:"cache_read_input_tokens"`
				CreationInputTokens int64 `json:"cache_creation_input_tokens"`
			} `json:"usage"`
		} `json:"message"`
	}
	if err := json.Unmarshal([]byte(data), &p); err != nil {
		s.err = schema.Wrap(err, schema.CodeInvalidOutput, "bad message_start")
		return
	}
	s.msg.ID = p.Message.ID
	s.msg.Model = p.Message.Model
	s.msg.CreatedAt = time.Now()
	s.usage = &schema.Usage{
		InputTokens:      p.Message.Usage.InputTokens,
		OutputTokens:     p.Message.Usage.OutputTokens,
		CacheReadTokens:  p.Message.Usage.CacheReadTokens,
		CacheWriteTokens: p.Message.Usage.CreationInputTokens,
		Known:            true,
	}
}

func (s *stream) onBlockStart(data string) {
	var p struct {
		Index int `json:"index"`
		Block struct {
			Type     string `json:"type"`
			ID       string `json:"id"`   // tool_use
			Name     string `json:"name"` // tool_use
			Text     string `json:"text"`
			Thinking string `json:"thinking"`
			Data     string `json:"data"` // redacted_thinking
		} `json:"content_block"`
	}
	if err := json.Unmarshal([]byte(data), &p); err != nil {
		s.err = schema.Wrap(err, schema.CodeInvalidOutput, "bad content_block_start")
		return
	}
	b := s.ensureBlock(p.Index)
	switch p.Block.Type {
	case "text":
		b.Type = schema.BlockText
		b.Text = p.Block.Text
	case "thinking":
		b.Type = schema.BlockThinking
		b.Thinking = p.Block.Thinking
	case "redacted_thinking":
		b.Type = schema.BlockRedactedThinking
		b.Redacted = p.Block.Data
	case "tool_use":
		b.Type = schema.BlockToolUse
		b.ToolCallID = p.Block.ID
		b.ToolName = p.Block.Name
		s.queue = append(s.queue, model.StreamEvent{
			Type:       model.EventToolCallDelta,
			Index:      p.Index,
			ToolCallID: b.ToolCallID,
			ToolName:   b.ToolName,
		})
	default:
		b.Type = schema.BlockType(p.Block.Type)
	}
}

func (s *stream) onBlockDelta(data string) {
	var p struct {
		Index int `json:"index"`
		Delta struct {
			Type        string `json:"type"`
			Text        string `json:"text"`         // text_delta
			Thinking    string `json:"thinking"`     // thinking_delta
			Signature   string `json:"signature"`    // signature_delta
			PartialJSON string `json:"partial_json"` // input_json_delta
		} `json:"delta"`
	}
	if err := json.Unmarshal([]byte(data), &p); err != nil {
		s.err = schema.Wrap(err, schema.CodeInvalidOutput, "bad content_block_delta")
		return
	}
	b := s.ensureBlock(p.Index)
	switch p.Delta.Type {
	case "text_delta":
		b.Text += p.Delta.Text
		s.queue = append(s.queue, model.StreamEvent{
			Type: model.EventTextDelta, Index: p.Index, Delta: p.Delta.Text})
	case "thinking_delta":
		b.Thinking += p.Delta.Thinking
		s.queue = append(s.queue, model.StreamEvent{
			Type: model.EventThinkingDelta, Index: p.Index, Delta: p.Delta.Thinking})
	case "signature_delta":
		b.Signature += p.Delta.Signature
	case "input_json_delta":
		buf := s.jsonIn[p.Index]
		if buf == nil {
			buf = &bytes.Buffer{}
			s.jsonIn[p.Index] = buf
		}
		buf.WriteString(p.Delta.PartialJSON)
		s.queue = append(s.queue, model.StreamEvent{
			Type: model.EventToolCallDelta, Index: p.Index,
			ToolCallID: b.ToolCallID, ToolName: b.ToolName,
			Delta: p.Delta.PartialJSON})
	}
}

func (s *stream) onBlockStop(data string) {
	var p struct {
		Index int `json:"index"`
	}
	if err := json.Unmarshal([]byte(data), &p); err != nil {
		s.err = schema.Wrap(err, schema.CodeInvalidOutput, "bad content_block_stop")
		return
	}
	if p.Index >= len(s.blocks) || s.blocks[p.Index] == nil {
		return
	}
	b := s.blocks[p.Index]
	if b.Type != schema.BlockToolUse {
		return
	}
	raw := []byte("{}")
	if buf := s.jsonIn[p.Index]; buf != nil && buf.Len() > 0 {
		raw = buf.Bytes()
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		s.err = schema.Wrap(err, schema.CodeInvalidOutput,
			"tool_use input is not valid JSON: %s", clip.Bytes(string(raw), 200))
		return
	}
	b.Input = json.RawMessage(raw)
}

func (s *stream) onMessageDelta(data string) {
	var p struct {
		Delta struct {
			StopReason   string `json:"stop_reason"`
			StopSequence string `json:"stop_sequence"`
		} `json:"delta"`
		Usage struct {
			OutputTokens        int64 `json:"output_tokens"`
			CacheReadTokens     int64 `json:"cache_read_input_tokens"`
			CreationInputTokens int64 `json:"cache_creation_input_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal([]byte(data), &p); err != nil {
		s.err = schema.Wrap(err, schema.CodeInvalidOutput, "bad message_delta")
		return
	}
	if p.Delta.StopReason != "" {
		s.msg.StopReason = mapStopReason(p.Delta.StopReason)
	}
	if s.usage == nil {
		s.usage = &schema.Usage{Known: true}
	}
	s.usage.OutputTokens = p.Usage.OutputTokens
	if p.Usage.CacheReadTokens > 0 {
		s.usage.CacheReadTokens = p.Usage.CacheReadTokens
	}
	if p.Usage.CreationInputTokens > 0 {
		s.usage.CacheWriteTokens = p.Usage.CreationInputTokens
	}
}

func (s *stream) onMessageStop() {
	s.finished = true
	s.msg.Usage = s.usage
	s.msg.Content = s.scratchBlocks()
	model.TagMessageThinking(s.msg, model.WireAnthropic)
	s.queue = append(s.queue, model.StreamEvent{
		Type:    model.EventMessageDone,
		Message: s.msg,
	})
	s.done = true
}

// scratchBlocks returns the accumulated content blocks in index order.
func (s *stream) scratchBlocks() []schema.Block {
	out := make([]schema.Block, 0, len(s.blocks))
	for _, b := range s.blocks {
		if b != nil {
			out = append(out, *b)
		}
	}
	return out
}

func (s *stream) ensureBlock(idx int) *schema.Block {
	for len(s.blocks) <= idx {
		s.blocks = append(s.blocks, nil)
	}
	if s.blocks[idx] == nil {
		s.blocks[idx] = &schema.Block{}
	}
	return s.blocks[idx]
}

// mapStreamError converts an in-stream "error" event to a schema error.
func (s *stream) mapStreamError(data string) error {
	var p struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal([]byte(data), &p) != nil {
		return schema.Errorf(schema.CodeProviderUnavailable, "stream error")
	}
	switch p.Error.Type {
	case "overloaded_error":
		return schema.Errorf(schema.CodeProviderUnavailable, "%s", p.Error.Message)
	case "invalid_request_error":
		e := schema.Errorf(schema.CodeInvalidInput, "%s", p.Error.Message)
		return e
	default:
		return schema.Errorf(schema.CodeProviderUnavailable, "%s: %s", p.Error.Type, p.Error.Message)
	}
}

func mapStopReason(r string) string {
	switch r {
	case "end_turn":
		return schema.StopEndTurn
	case "tool_use":
		return schema.StopToolUse
	case "max_tokens":
		return schema.StopMaxTokens
	case "stop_sequence":
		return schema.StopSequence
	case "refusal":
		return schema.StopRefusal
	default:
		return r
	}
}
