// Package bedrock serves Amazon Bedrock models through the Converse
// Stream API (one wire format for Claude, Nova, Llama, Mistral, DeepSeek,
// …): AWS SigV4 or a Bedrock API key, the binary eventstream response
// decoded on the standard library.
package bedrock

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/threads3/threads3/internal/apierr"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Config configures a Bedrock model.
type Config struct {
	Region string
	// Model is a model id or inference profile, e.g.
	// "us.anthropic.claude-sonnet-4-5-20250929-v1:0".
	Model string
	// Credentials sign requests (SigV4); BearerToken (a Bedrock API key)
	// is used instead when set.
	Credentials Credentials
	BearerToken string
	// Endpoint overrides https://bedrock-runtime.<region>.amazonaws.com.
	Endpoint   string
	MaxContext int // default 200000 for Claude, else 128000
	// MaxOutputTokens is the default maxTokens (4096).
	MaxOutputTokens int
	HTTPClient      *http.Client
	now             func() time.Time
}

// Client is a model.Model on Bedrock.
type Client struct{ cfg Config }

// New returns a Client for cfg.
func New(cfg Config) *Client {
	if cfg.Endpoint == "" {
		cfg.Endpoint = "https://bedrock-runtime." + cfg.Region + ".amazonaws.com"
	}
	cfg.Endpoint = strings.TrimSuffix(cfg.Endpoint, "/")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	if cfg.MaxContext <= 0 {
		cfg.MaxContext = 128000
		if isClaude(cfg.Model) {
			cfg.MaxContext = 200000
		}
	}
	if cfg.MaxOutputTokens <= 0 {
		cfg.MaxOutputTokens = 4096
	}
	if cfg.now == nil {
		cfg.now = time.Now
	}
	return &Client{cfg: cfg}
}

func isClaude(m string) bool { return strings.Contains(m, "anthropic.") }

// Info returns the provider and model name.
func (c *Client) Info() model.Info { return model.Info{Provider: "bedrock", Model: c.cfg.Model} }

// Capabilities reports the Converse feature set (images and PDFs; Claude
// thinking).
func (c *Client) Capabilities() model.Capabilities {
	return model.Capabilities{Tools: true, ParallelTools: true, Thinking: isClaude(c.cfg.Model), Images: true, Documents: true,
		MaxContext: c.cfg.MaxContext}
}

// Stream issues a ConverseStream call.
func (c *Client) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	if c.cfg.Model == "" || c.cfg.Region == "" && c.cfg.Endpoint == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "bedrock: model and region are required")
	}
	req = model.ConvertRequest(req, model.WireAnthropic)
	body, err := json.Marshal(c.buildRequest(req))
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "encode request")
	}
	u, err := url.Parse(c.cfg.Endpoint)
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "bedrock endpoint")
	}
	// the model id (":" and "/" in ids and ARNs) is one encoded segment
	u.Path, u.RawPath = u.Path+"/model/"+c.cfg.Model+"/converse-stream", u.EscapedPath()+"/model/"+uriEncode(c.cfg.Model)+"/converse-stream"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, schema.Wrap(err, schema.CodeInvalidInput, "build request")
	}
	httpReq.Header.Set("content-type", "application/json")
	httpReq.Header.Set("accept", "application/vnd.amazon.eventstream")
	if c.cfg.BearerToken != "" {
		httpReq.Header.Set("authorization", "Bearer "+c.cfg.BearerToken)
	} else {
		if c.cfg.Credentials.AccessKeyID == "" {
			return nil, schema.Errorf(schema.CodeUnauthorized, "bedrock: no AWS credentials")
		}
		sign(httpReq, body, c.cfg.Credentials, regionOf(c.cfg), "bedrock", c.cfg.now())
	}
	resp, err := model.CaptureDo(ctx, c.cfg.HTTPClient, httpReq, body)
	if err != nil {
		return nil, apierr.NetError(err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return nil, httpError(resp, b)
	}
	return &stream{ctx: ctx, body: resp.Body, rd: newFrameReader(resp.Body), model: c.cfg.Model, blocks: map[int]int{}}, nil
}

// regionOf is the signing region (from the endpoint when only it is set).
func regionOf(cfg Config) string {
	if cfg.Region != "" {
		return cfg.Region
	}
	host := strings.TrimPrefix(strings.TrimPrefix(cfg.Endpoint, "https://"), "http://")
	if rest, ok := strings.CutPrefix(host, "bedrock-runtime."); ok {
		r, _, _ := strings.Cut(rest, ".")
		return r
	}
	return "us-east-1"
}

func httpError(resp *http.Response, b []byte) *schema.Error {
	e := apierr.FromResponse(resp, b)
	if overflow(string(b)) {
		e.Code = schema.CodeContextOverflow
	}
	if strings.Contains(resp.Header.Get("x-amzn-ErrorType"), "ThrottlingException") {
		e.Code, e.Retryable = schema.CodeRateLimited, true
	}
	return e
}

func overflow(msg string) bool {
	m := strings.ToLower(msg)
	return strings.Contains(m, "too long") || strings.Contains(m, "too many input tokens") || strings.Contains(m, "context window") || strings.Contains(m, "maximum context length")
}

// --- request mapping -----------------------------------------------------

type obj = map[string]any

var effortBudget = map[string]int{"low": 2048, "medium": 8192, "high": 16384}

func (c *Client) buildRequest(req *model.Request) obj {
	out := obj{}
	cache := isClaude(c.cfg.Model) && !cacheOff(req)
	if req.System != "" {
		sys := []obj{{"text": req.System}}
		if cache {
			sys = append(sys, obj{"cachePoint": obj{"type": "default"}})
		}
		out["system"] = sys
	}
	used := map[string]bool{} // tool names in the history
	msgs := make([]obj, 0, len(req.Messages))
	for _, m := range req.Messages {
		var content []obj
		for _, b := range m.Content {
			if cb := block(b, used); cb != nil {
				content = append(content, cb)
			}
		}
		if len(content) == 0 {
			continue
		}
		role := "user"
		if m.Role == schema.RoleAssistant {
			role = "assistant"
		}
		if n := len(msgs); n > 0 && msgs[n-1]["role"] == role {
			msgs[n-1]["content"] = append(msgs[n-1]["content"].([]obj), content...)
			continue
		}
		msgs = append(msgs, obj{"role": role, "content": content})
	}
	if cache && len(msgs) > 0 {
		last := msgs[len(msgs)-1]
		last["content"] = append(last["content"].([]obj), obj{"cachePoint": obj{"type": "default"}})
	}
	out["messages"] = msgs
	inf := obj{"maxTokens": req.MaxOutputTokens}
	if req.MaxOutputTokens <= 0 {
		inf["maxTokens"] = c.cfg.MaxOutputTokens
	}
	thinking := 0
	if req.Thinking != nil && isClaude(c.cfg.Model) {
		thinking = req.Thinking.BudgetTokens
		if thinking <= 0 {
			thinking = effortBudget[req.Thinking.Effort]
		}
		thinking = max(thinking, 1024)
		if inf["maxTokens"].(int) <= thinking {
			inf["maxTokens"] = thinking + c.cfg.MaxOutputTokens
		}
		out["additionalModelRequestFields"] = obj{"thinking": obj{"type": "enabled", "budget_tokens": thinking}}
	}
	if thinking == 0 { // sampling is fixed while thinking
		if req.Temperature != nil {
			inf["temperature"] = *req.Temperature
		} else if req.TopP != nil {
			inf["topP"] = *req.TopP
		}
	}
	if len(req.Stop) > 0 {
		inf["stopSequences"] = req.Stop
	}
	out["inferenceConfig"] = inf
	var tools []obj
	for _, t := range req.Tools {
		sch := t.InputSchema
		if len(sch) == 0 {
			sch = json.RawMessage(`{"type":"object"}`)
		}
		tools = append(tools, obj{"toolSpec": obj{"name": t.Name, "description": cmpOr(t.Description, t.Name), "inputSchema": obj{"json": sch}}})
	}
	// Converse needs toolConfig whenever the history holds tool blocks: a
	// tool-free call declares the history's tools with an open schema
	if len(tools) == 0 {
		for _, name := range slices.Sorted(maps.Keys(used)) {
			tools = append(tools, obj{"toolSpec": obj{"name": name, "description": name, "inputSchema": obj{"json": json.RawMessage(`{"type":"object"}`)}}})
		}
	}
	if len(tools) > 0 {
		if cache {
			tools = append(tools, obj{"cachePoint": obj{"type": "default"}})
		}
		tc := obj{"tools": tools}
		switch req.ToolChoice {
		case "", "auto", "none":
		case "required":
			tc["toolChoice"] = obj{"any": obj{}}
		default:
			tc["toolChoice"] = obj{"tool": obj{"name": req.ToolChoice}}
		}
		out["toolConfig"] = tc
	}
	return out
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func cacheOff(req *model.Request) bool {
	var v string
	if raw, ok := req.Options["anthropic.cache"]; ok {
		_ = json.Unmarshal(raw, &v)
	}
	return v == "off"
}

// block maps one content block; used collects tool names.
func block(b schema.Block, used map[string]bool) obj {
	switch b.Type {
	case schema.BlockText:
		if b.Text == "" {
			return nil
		}
		return obj{"text": b.Text}
	case schema.BlockImage:
		if f := imageFormat(b.MediaType); f != "" && len(b.Data) > 0 {
			return obj{"image": obj{"format": f, "source": obj{"bytes": b.Data}}}
		}
		return obj{"text": b.Omitted()}
	case schema.BlockDocument:
		if len(b.Data) > 0 {
			return obj{"document": obj{"format": "pdf", "name": docName(b.Name), "source": obj{"bytes": b.Data}}}
		}
		return obj{"text": b.Omitted()}
	case schema.BlockAudio, schema.BlockVideo:
		return obj{"text": b.Omitted()}
	case schema.BlockToolUse:
		used[b.ToolName] = true
		in := b.Input
		if len(in) == 0 {
			in = json.RawMessage(`{}`)
		}
		return obj{"toolUse": obj{"toolUseId": b.ToolCallID, "name": b.ToolName, "input": in}}
	case schema.BlockToolResult:
		var content []obj
		for _, sub := range b.Content {
			switch sub.Type {
			case schema.BlockText:
				if sub.Text != "" {
					content = append(content, obj{"text": sub.Text})
				}
			case schema.BlockImage:
				if f := imageFormat(sub.MediaType); f != "" && len(sub.Data) > 0 {
					content = append(content, obj{"image": obj{"format": f, "source": obj{"bytes": sub.Data}}})
				}
			case schema.BlockDocument:
				if len(sub.Data) > 0 {
					content = append(content, obj{"document": obj{"format": "pdf", "name": docName(sub.Name), "source": obj{"bytes": sub.Data}}})
				}
			default:
				content = append(content, obj{"text": sub.Omitted()})
			}
		}
		if b.Text != "" {
			content = append(content, obj{"text": b.Text})
		}
		if len(content) == 0 {
			content = []obj{{"text": "(no output)"}}
		}
		status := "success"
		if b.IsError {
			status = "error"
		}
		return obj{"toolResult": obj{"toolUseId": b.ToolCallID, "content": content, "status": status}}
	case schema.BlockThinking:
		if b.Signature == "" {
			return nil // unsigned reasoning cannot be sent back
		}
		return obj{"reasoningContent": obj{"reasoningText": obj{"text": b.Thinking, "signature": b.Signature}}}
	case schema.BlockRedactedThinking:
		return obj{"reasoningContent": obj{"redactedContent": []byte(b.Redacted)}}
	}
	return nil
}

func imageFormat(mt string) string {
	switch mt {
	case "image/png":
		return "png"
	case "image/jpeg", "image/jpg":
		return "jpeg"
	case "image/gif":
		return "gif"
	case "image/webp":
		return "webp"
	}
	return ""
}

// docName keeps what Converse allows in a document name (letters, digits,
// single spaces, hyphens, parentheses, square brackets).
func docName(n string) string {
	n = strings.TrimSuffix(n, ".pdf")
	var b strings.Builder
	space := false
	for _, r := range n {
		ok := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-()[]", r)
		switch {
		case ok:
			b.WriteRune(r)
			space = false
		case !space && b.Len() > 0:
			b.WriteByte(' ')
			space = true
		}
	}
	if s := strings.TrimSpace(b.String()); s != "" {
		return s
	}
	return "document"
}

// --- response streaming --------------------------------------------------

type event struct {
	ContentBlockIndex int `json:"contentBlockIndex"`
	Start             *struct {
		ToolUse *struct {
			ToolUseID string `json:"toolUseId"`
			Name      string `json:"name"`
		} `json:"toolUse"`
	} `json:"start"`
	Delta *struct {
		Text    *string `json:"text"`
		ToolUse *struct {
			Input string `json:"input"`
		} `json:"toolUse"`
		ReasoningContent *struct {
			Text            *string `json:"text"`
			Signature       string  `json:"signature"`
			RedactedContent []byte  `json:"redactedContent"`
		} `json:"reasoningContent"`
	} `json:"delta"`
	StopReason string `json:"stopReason"`
	Usage      *struct {
		InputTokens           int64 `json:"inputTokens"`
		OutputTokens          int64 `json:"outputTokens"`
		CacheReadInputTokens  int64 `json:"cacheReadInputTokens"`
		CacheWriteInputTokens int64 `json:"cacheWriteInputTokens"`
	} `json:"usage"`
	Message string `json:"message"`
}

type stream struct {
	ctx    context.Context
	body   io.Closer
	rd     *frameReader
	model  string
	queue  []model.StreamEvent
	msg    schema.Message
	blocks map[int]int // Converse block index → msg.Content index
	inputs map[int]*strings.Builder
	stop   string
	usage  *schema.Usage
	seen   bool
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
		f, err := s.rd.next()
		switch {
		case errors.Is(err, io.EOF):
			if !s.seen {
				s.err = schema.Errorf(schema.CodeProviderUnavailable, "stream ended without a response")
				continue
			}
			s.complete()
			continue
		case err != nil:
			s.err = apierr.NetError(err)
			continue
		}
		if cerr := s.ctx.Err(); cerr != nil {
			s.err = apierr.NetError(cerr)
			continue
		}
		var ev event
		_ = json.Unmarshal(f.payload, &ev)
		if f.headers[":message-type"] == "exception" || f.headers[":message-type"] == "error" {
			s.err = streamError(cmpOr(f.headers[":exception-type"], f.headers[":error-code"]), cmpOr(ev.Message, f.headers[":error-message"]))
			continue
		}
		s.seen = true
		s.handle(f.headers[":event-type"], ev)
	}
}

func streamError(kind, msg string) *schema.Error {
	e := &schema.Error{Message: kind + ": " + msg, EffectKnown: true}
	switch {
	case kind == "throttlingException":
		e.Code, e.Retryable = schema.CodeRateLimited, true
	case kind == "validationException" && overflow(msg):
		e.Code = schema.CodeContextOverflow
	case kind == "validationException" || kind == "accessDeniedException":
		e.Code = schema.CodeInvalidInput
	default: // internalServerException, modelStreamErrorException, serviceUnavailableException, …
		e.Code, e.Retryable = schema.CodeProviderUnavailable, true
	}
	return e
}

// open returns the msg.Content index of Converse block i, creating a block
// of type t.
func (s *stream) open(i int, t schema.BlockType) int {
	if k, ok := s.blocks[i]; ok && s.msg.Content[k].Type == t {
		return k
	}
	s.msg.Content = append(s.msg.Content, schema.Block{Type: t})
	s.blocks[i] = len(s.msg.Content) - 1
	return s.blocks[i]
}

func (s *stream) handle(kind string, ev event) {
	switch kind {
	case "contentBlockStart":
		if ev.Start != nil && ev.Start.ToolUse != nil {
			k := s.open(ev.ContentBlockIndex, schema.BlockToolUse)
			b := &s.msg.Content[k]
			b.ToolCallID, b.ToolName = cmpOr(ev.Start.ToolUse.ToolUseID, id.New("call")), ev.Start.ToolUse.Name
			s.queue = append(s.queue, model.StreamEvent{Type: model.EventToolCallDelta, Index: k, ToolCallID: b.ToolCallID, ToolName: b.ToolName})
		}
	case "contentBlockDelta":
		d := ev.Delta
		if d == nil {
			return
		}
		switch {
		case d.Text != nil:
			k := s.open(ev.ContentBlockIndex, schema.BlockText)
			s.msg.Content[k].Text += *d.Text
			if *d.Text != "" {
				s.queue = append(s.queue, model.StreamEvent{Type: model.EventTextDelta, Index: k, Delta: *d.Text})
			}
		case d.ToolUse != nil:
			k := s.open(ev.ContentBlockIndex, schema.BlockToolUse)
			if s.inputs == nil {
				s.inputs = map[int]*strings.Builder{}
			}
			if s.inputs[k] == nil {
				s.inputs[k] = &strings.Builder{}
			}
			s.inputs[k].WriteString(d.ToolUse.Input)
			b := s.msg.Content[k]
			s.queue = append(s.queue, model.StreamEvent{Type: model.EventToolCallDelta, Index: k, ToolCallID: b.ToolCallID, ToolName: b.ToolName, Delta: d.ToolUse.Input})
		case d.ReasoningContent != nil:
			rc := d.ReasoningContent
			if len(rc.RedactedContent) > 0 {
				k := s.open(ev.ContentBlockIndex, schema.BlockRedactedThinking)
				s.msg.Content[k].Redacted += string(rc.RedactedContent)
				return
			}
			k := s.open(ev.ContentBlockIndex, schema.BlockThinking)
			if rc.Text != nil && *rc.Text != "" {
				s.msg.Content[k].Thinking += *rc.Text
				s.queue = append(s.queue, model.StreamEvent{Type: model.EventThinkingDelta, Index: k, Delta: *rc.Text})
			}
			if rc.Signature != "" {
				s.msg.Content[k].Signature += rc.Signature
			}
		}
	case "messageStop":
		s.stop = ev.StopReason
	case "metadata":
		if u := ev.Usage; u != nil {
			s.usage = &schema.Usage{InputTokens: u.InputTokens, OutputTokens: u.OutputTokens,
				CacheReadTokens: u.CacheReadInputTokens, CacheWriteTokens: u.CacheWriteInputTokens, Known: true}
		}
	}
}

func (s *stream) complete() {
	s.done = true
	m := s.msg
	m.Role, m.Model, m.ID = schema.RoleAssistant, s.model, id.New("msg")
	calls := false
	for k := range m.Content {
		b := &m.Content[k]
		if b.Type != schema.BlockToolUse {
			continue
		}
		calls = true
		if in := s.inputs[k]; in != nil && strings.TrimSpace(in.String()) != "" {
			b.Input = json.RawMessage(in.String())
		}
		if !json.Valid(b.Input) {
			b.Input = json.RawMessage(`{}`)
		}
	}
	m.Usage = s.usage
	if m.Usage == nil {
		m.Usage = &schema.Usage{}
	}
	switch s.stop {
	case "max_tokens", "model_context_window_exceeded":
		m.StopReason = schema.StopMaxTokens
	case "guardrail_intervened", "content_filtered":
		m.StopReason = schema.StopRefusal
	case "tool_use":
		m.StopReason = schema.StopToolUse
	default:
		m.StopReason = schema.StopEndTurn
		if calls {
			m.StopReason = schema.StopToolUse
		}
	}
	model.TagMessageThinking(&m, model.WireAnthropic)
	s.queue = append(s.queue, model.StreamEvent{Type: model.EventMessageDone, Message: &m})
}
