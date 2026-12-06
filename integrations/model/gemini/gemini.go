// Package gemini adapts Google's Gemini API (generateContent, streamed
// as SSE) to the model.Model interface using only net/http: tools as
// function declarations (JSON Schema), thinking with thought signatures
// round-tripped verbatim (Gemini 3 rejects a turn whose signatures are
// missing), images / PDFs / audio / video as inline data, and native
// JSON-schema replies (Request.ResponseFormat).
package gemini

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/threads3/threads3/internal/apierr"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/internal/sse"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// SignatureKey is the Block.ProviderMeta key keeping a part's
// thoughtSignature (a JSON string) so it is sent back as received.
const SignatureKey = "gemini.thought_signature"

// callIDKey is the Block.ProviderMeta key of the id Gemini gave a
// function call (JSON string; absent = none, the block's id is ours and
// is not sent back).
const callIDKey = "gemini.call_id"

// Reasoning effort → thinking budget (effort-only requests).
var effortBudget = map[string]int{"low": 2048, "medium": 8192, "high": 16384}

// Config configures a Gemini API client.
type Config struct {
	APIKey     string       // sent as x-goog-api-key, never in the URL
	BaseURL    string       // defaults to https://generativelanguage.googleapis.com/v1beta
	Model      string       // e.g. "gemini-2.5-flash"
	HTTPClient *http.Client // defaults to http.DefaultClient
	// MaxContext is reported via Capabilities (default 1048576).
	MaxContext int
	// Auth, when set, authorizes requests instead of the x-goog-api-key
	// header (Vertex AI: Google OAuth; BaseURL …/publishers/google).
	Auth model.Authorizer
	// ProviderName labels Info().Provider (default "gemini").
	ProviderName string
}

// Client is a model.Model backed by the Gemini API.
type Client struct{ cfg Config }

// New returns a Client for cfg.
func New(cfg Config) *Client {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://generativelanguage.googleapis.com/v1beta"
	}
	cfg.BaseURL = strings.TrimSuffix(cfg.BaseURL, "/")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	if cfg.MaxContext <= 0 {
		cfg.MaxContext = 1 << 20
	}
	if cfg.ProviderName == "" {
		cfg.ProviderName = "gemini"
	}
	return &Client{cfg: cfg}
}

// Info returns the provider and model name.
func (c *Client) Info() model.Info {
	return model.Info{Provider: c.cfg.ProviderName, Model: c.cfg.Model}
}

// Capabilities reports Gemini's feature set.
func (c *Client) Capabilities() model.Capabilities {
	return model.Capabilities{Tools: true, ParallelTools: true, Thinking: true, Images: true, Documents: true,
		Audio: true, Video: true, StructuredOutput: true, MaxContext: c.cfg.MaxContext}
}

// Stream issues a streamGenerateContent call.
func (c *Client) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	if c.cfg.Model == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "model not set")
	}
	req = model.ConvertRequest(req, model.WireGemini)
	body, err := json.Marshal(buildRequest(req))
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "encode request")
	}
	u := c.cfg.BaseURL + "/models/" + url.PathEscape(c.cfg.Model) + ":streamGenerateContent?alt=sse"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "build request")
	}
	httpReq.Header.Set("content-type", "application/json")
	if c.cfg.Auth != nil {
		if err := c.cfg.Auth.Authorize(ctx, httpReq, body); err != nil {
			return nil, schema.Wrap(err, schema.CodeUnauthorized, "authorize request")
		}
	} else {
		httpReq.Header.Set("x-goog-api-key", c.cfg.APIKey)
	}
	resp, err := model.CaptureDo(ctx, c.cfg.HTTPClient, httpReq, body)
	if err != nil {
		return nil, apierr.NetError(err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		e := apierr.FromResponse(resp, b)
		if resp.StatusCode == http.StatusBadRequest && strings.Contains(strings.ToLower(string(b)), "exceeds the maximum number of tokens") {
			e.Code = schema.CodeContextOverflow
		}
		return nil, e
	}
	return &stream{ctx: ctx, body: resp.Body, rd: sse.NewReader(resp.Body), model: c.cfg.Model}, nil
}

// --- request mapping -----------------------------------------------------

type part map[string]any

type content struct {
	Role  string `json:"role,omitempty"`
	Parts []part `json:"parts"`
}

type apiRequest struct {
	Contents          []content      `json:"contents"`
	SystemInstruction *content       `json:"systemInstruction,omitempty"`
	Tools             []any          `json:"tools,omitempty"`
	ToolConfig        map[string]any `json:"toolConfig,omitempty"`
	GenerationConfig  map[string]any `json:"generationConfig,omitempty"`
}

func buildRequest(req *model.Request) apiRequest {
	ar := apiRequest{Contents: []content{}}
	ids := map[string]string{} // our call id → Gemini's
	for _, m := range req.Messages {
		for _, b := range m.Content {
			var gid string
			if raw, ok := b.ProviderMeta[callIDKey]; ok && b.Type == schema.BlockToolUse && json.Unmarshal(raw, &gid) == nil {
				ids[b.ToolCallID] = gid
			}
		}
	}
	if req.System != "" {
		ar.SystemInstruction = &content{Parts: []part{{"text": req.System}}}
	}
	for _, m := range req.Messages {
		role := "user"
		if m.Role == schema.RoleAssistant {
			role = "model"
		}
		var parts []part
		for _, b := range m.Content {
			parts = append(parts, mapBlock(b, ids)...)
		}
		if len(parts) == 0 {
			continue
		}
		// consecutive turns of one role merge (tool results after user text)
		if n := len(ar.Contents); n > 0 && ar.Contents[n-1].Role == role {
			ar.Contents[n-1].Parts = append(ar.Contents[n-1].Parts, parts...)
			continue
		}
		ar.Contents = append(ar.Contents, content{Role: role, Parts: parts})
	}
	if len(req.Tools) > 0 {
		var decls []map[string]any
		for _, t := range req.Tools {
			d := map[string]any{"name": t.Name, "description": t.Description}
			if len(t.InputSchema) > 0 && !emptyObjectSchema(t.InputSchema) {
				d["parametersJsonSchema"] = t.InputSchema
			}
			decls = append(decls, d)
		}
		ar.Tools = []any{map[string]any{"functionDeclarations": decls}}
		switch req.ToolChoice {
		case "", "auto":
		case "none":
			ar.ToolConfig = map[string]any{"functionCallingConfig": map[string]any{"mode": "NONE"}}
		case "required":
			ar.ToolConfig = map[string]any{"functionCallingConfig": map[string]any{"mode": "ANY"}}
		default:
			ar.ToolConfig = map[string]any{"functionCallingConfig": map[string]any{"mode": "ANY", "allowedFunctionNames": []string{req.ToolChoice}}}
		}
	}
	gc := map[string]any{}
	if req.MaxOutputTokens > 0 {
		gc["maxOutputTokens"] = req.MaxOutputTokens
	}
	if req.Temperature != nil {
		gc["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		gc["topP"] = *req.TopP
	}
	if len(req.Stop) > 0 {
		gc["stopSequences"] = req.Stop
	}
	if t := req.Thinking; t != nil {
		budget := t.BudgetTokens
		if budget <= 0 {
			budget = effortBudget[t.Effort]
		}
		tc := map[string]any{"includeThoughts": true}
		if budget > 0 {
			tc["thinkingBudget"] = budget
		}
		gc["thinkingConfig"] = tc
	}
	if rf := req.ResponseFormat; rf != nil {
		gc["responseMimeType"] = "application/json"
		gc["responseJsonSchema"] = rf.Schema
	}
	if len(gc) > 0 {
		ar.GenerationConfig = gc
	}
	return ar
}

func emptyObjectSchema(s json.RawMessage) bool {
	var v map[string]any
	if json.Unmarshal(s, &v) != nil {
		return false
	}
	props, _ := v["properties"].(map[string]any)
	return len(props) == 0 && v["anyOf"] == nil && v["oneOf"] == nil
}

// signed adds a block's thought signature to p.
func signed(p part, b schema.Block) part {
	if raw, ok := b.ProviderMeta[SignatureKey]; ok {
		var sig string
		if json.Unmarshal(raw, &sig) == nil && sig != "" {
			p["thoughtSignature"] = sig
		}
	}
	return p
}

func inline(b schema.Block) part {
	if b.URL != "" && len(b.Data) == 0 {
		return part{"fileData": map[string]any{"mimeType": b.MediaType, "fileUri": b.URL}}
	}
	return part{"inlineData": map[string]any{"mimeType": b.MediaType, "data": base64.StdEncoding.EncodeToString(b.Data)}}
}

func mapBlock(b schema.Block, ids map[string]string) []part {
	switch b.Type {
	case schema.BlockText:
		if b.Text == "" && b.ProviderMeta[SignatureKey] == nil {
			return nil
		}
		return []part{signed(part{"text": b.Text}, b)}
	case schema.BlockThinking:
		if b.Thinking == "" && b.Signature == "" {
			return nil
		}
		p := part{"text": b.Thinking, "thought": true}
		if b.Signature != "" {
			p["thoughtSignature"] = b.Signature
		}
		return []part{p}
	case schema.BlockRedactedThinking:
		return nil
	case schema.BlockImage, schema.BlockDocument, schema.BlockAudio, schema.BlockVideo:
		if b.MediaType == "" {
			return []part{{"text": b.Omitted()}}
		}
		return []part{inline(b)}
	case schema.BlockToolUse:
		var args map[string]any
		_ = json.Unmarshal(b.Input, &args)
		if args == nil {
			args = map[string]any{}
		}
		fc := map[string]any{"name": b.ToolName, "args": args}
		if gid := ids[b.ToolCallID]; gid != "" {
			fc["id"] = gid
		}
		return []part{signed(part{"functionCall": fc}, b)}
	case schema.BlockToolResult:
		var text strings.Builder
		var media []part
		for _, sub := range b.Content {
			switch sub.Type {
			case schema.BlockText:
				text.WriteString(sub.Text)
			case schema.BlockImage, schema.BlockDocument, schema.BlockAudio, schema.BlockVideo:
				media = append(media, inline(sub))
			}
		}
		key := "output"
		if b.IsError {
			key = "error"
		}
		fr := map[string]any{"name": b.ToolName, "response": map[string]any{key: text.String()}}
		if gid := ids[b.ToolCallID]; gid != "" {
			fr["id"] = gid
		}
		// media a tool returned follow its response as parts of the turn
		return append([]part{{"functionResponse": fr}}, media...)
	}
	if b.Text != "" {
		return []part{{"text": b.Text}}
	}
	return nil
}

// --- response streaming --------------------------------------------------

type chunk struct {
	ResponseID   string `json:"responseId"`
	ModelVersion string `json:"modelVersion"`
	Candidates   []struct {
		Content struct {
			Parts []struct {
				Text             *string `json:"text"`
				Thought          bool    `json:"thought"`
				ThoughtSignature string  `json:"thoughtSignature"`
				FunctionCall     *struct {
					ID   string          `json:"id"`
					Name string          `json:"name"`
					Args json.RawMessage `json:"args"`
				} `json:"functionCall"`
			} `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
	} `json:"candidates"`
	PromptFeedback *struct {
		BlockReason string `json:"blockReason"`
	} `json:"promptFeedback"`
	UsageMetadata *struct {
		PromptTokenCount        int64 `json:"promptTokenCount"`
		CandidatesTokenCount    int64 `json:"candidatesTokenCount"`
		CachedContentTokenCount int64 `json:"cachedContentTokenCount"`
		ThoughtsTokenCount      int64 `json:"thoughtsTokenCount"`
	} `json:"usageMetadata"`
}

type stream struct {
	ctx   context.Context
	body  io.Closer
	rd    *sse.Reader
	model string

	queue  []model.StreamEvent
	msg    schema.Message
	finish string
	usage  *schema.Usage
	seen   bool // a chunk arrived
	done   bool
	err    error
}

func (s *stream) Close() error { return s.body.Close() }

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
		if err == io.EOF {
			if !s.seen {
				s.err = schema.Errorf(schema.CodeProviderUnavailable, "stream ended without a response")
				return model.StreamEvent{}, s.err
			}
			s.complete()
			continue
		}
		if err != nil {
			s.err = apierr.NetError(err)
			continue
		}
		if cerr := s.ctx.Err(); cerr != nil {
			s.err = apierr.NetError(cerr)
			continue
		}
		var c chunk
		if strings.TrimSpace(ev.Data) == "" {
			continue
		}
		if err := json.Unmarshal([]byte(ev.Data), &c); err != nil {
			s.err = schema.Wrap(err, schema.CodeInvalidOutput, "bad stream chunk")
			continue
		}
		s.handle(c)
	}
}

// last is the open block of type t, or a new one.
func (s *stream) last(t schema.BlockType) (*schema.Block, int) {
	if n := len(s.msg.Content); n > 0 && s.msg.Content[n-1].Type == t {
		return &s.msg.Content[n-1], n - 1
	}
	s.msg.Content = append(s.msg.Content, schema.Block{Type: t})
	return &s.msg.Content[len(s.msg.Content)-1], len(s.msg.Content) - 1
}

func (s *stream) handle(c chunk) {
	s.seen = true
	if s.msg.ID == "" && c.ResponseID != "" {
		s.msg.ID = c.ResponseID
	}
	if c.ModelVersion != "" {
		s.msg.Model = c.ModelVersion
	}
	if u := c.UsageMetadata; u != nil {
		s.usage = &schema.Usage{InputTokens: u.PromptTokenCount - u.CachedContentTokenCount, CacheReadTokens: u.CachedContentTokenCount,
			OutputTokens: u.CandidatesTokenCount + u.ThoughtsTokenCount, ReasoningTokens: u.ThoughtsTokenCount, Known: true}
	}
	if c.PromptFeedback != nil && c.PromptFeedback.BlockReason != "" {
		s.finish = "SAFETY"
	}
	if len(c.Candidates) == 0 {
		return
	}
	cand := c.Candidates[0]
	for _, p := range cand.Content.Parts {
		switch {
		case p.FunctionCall != nil:
			args := p.FunctionCall.Args
			if len(args) == 0 || string(args) == "null" {
				args = json.RawMessage(`{}`)
			}
			cid := p.FunctionCall.ID
			if cid == "" {
				cid = id.New("call")
			}
			b := schema.Block{Type: schema.BlockToolUse, ToolCallID: cid, ToolName: p.FunctionCall.Name, Input: args,
				ProviderMeta: map[string]json.RawMessage{}}
			if p.FunctionCall.ID != "" {
				b.ProviderMeta[callIDKey], _ = json.Marshal(p.FunctionCall.ID)
			}
			if p.ThoughtSignature != "" {
				b.ProviderMeta[SignatureKey], _ = json.Marshal(p.ThoughtSignature)
			}
			if len(b.ProviderMeta) == 0 {
				b.ProviderMeta = nil
			}
			s.msg.Content = append(s.msg.Content, b)
			i := len(s.msg.Content) - 1
			s.queue = append(s.queue,
				model.StreamEvent{Type: model.EventToolCallDelta, Index: i, ToolCallID: cid, ToolName: b.ToolName},
				model.StreamEvent{Type: model.EventToolCallDelta, Index: i, ToolCallID: cid, ToolName: b.ToolName, Delta: string(args)})
		case p.Thought:
			b, i := s.last(schema.BlockThinking)
			if p.Text != nil {
				b.Thinking += *p.Text
				if *p.Text != "" {
					s.queue = append(s.queue, model.StreamEvent{Type: model.EventThinkingDelta, Index: i, Delta: *p.Text})
				}
			}
			if p.ThoughtSignature != "" {
				b.Signature = p.ThoughtSignature
			}
		case p.Text != nil || p.ThoughtSignature != "":
			b, i := s.last(schema.BlockText)
			if b.ProviderMeta[SignatureKey] != nil && p.ThoughtSignature != "" {
				// a new signed part starts a block of its own
				s.msg.Content = append(s.msg.Content, schema.Block{Type: schema.BlockText})
				b, i = &s.msg.Content[len(s.msg.Content)-1], len(s.msg.Content)-1
			}
			if p.Text != nil && *p.Text != "" {
				b.Text += *p.Text
				s.queue = append(s.queue, model.StreamEvent{Type: model.EventTextDelta, Index: i, Delta: *p.Text})
			}
			if p.ThoughtSignature != "" {
				sig, _ := json.Marshal(p.ThoughtSignature)
				b.ProviderMeta = map[string]json.RawMessage{SignatureKey: sig}
			}
		}
	}
	if cand.FinishReason != "" {
		s.finish = cand.FinishReason
	}
}

// complete delivers message_done.
func (s *stream) complete() {
	s.done = true
	m := s.msg
	m.Role = schema.RoleAssistant
	if m.Model == "" {
		m.Model = s.model
	}
	model.TagMessageThinking(&m, model.WireGemini)
	m.Usage = s.usage
	if m.Usage == nil {
		m.Usage = &schema.Usage{}
	}
	calls := false
	for _, b := range m.Content {
		calls = calls || b.Type == schema.BlockToolUse
	}
	switch s.finish {
	case "MAX_TOKENS":
		m.StopReason = schema.StopMaxTokens
	case "SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "IMAGE_SAFETY":
		m.StopReason = schema.StopRefusal
	default:
		m.StopReason = schema.StopEndTurn
		if calls {
			m.StopReason = schema.StopToolUse
		}
	}
	s.queue = append(s.queue, model.StreamEvent{Type: model.EventMessageDone, Message: &m})
}
