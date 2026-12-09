package openai

// OpenAI Responses API support (Config.API == "responses"): POST
// {BaseURL}/responses with a streaming SSE response. Reasoning items
// round-trip verbatim through Block.ProviderMeta["openai.reasoning"]
// (encrypted_content), so the adapter requests
// include=["reasoning.encrypted_content"] and store=false.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/threads3/threads3/internal/apierr"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/sse"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// metaReasoning is the ProviderMeta key carrying the raw Responses
// reasoning item (with encrypted_content) so it can be replayed.
const metaReasoning = "openai.reasoning"

// streamResponses issues a streaming POST /responses call.
func (c *Client) streamResponses(ctx context.Context, req *model.Request) (model.Stream, error) {
	req = model.ConvertRequest(req, model.WireOpenAIResponse)
	body, err := c.buildResponsesRequest(req)
	if err != nil {
		return nil, err
	}
	resp, err := c.post(ctx, "/responses", body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return nil, apierr.FromResponse(resp, b)
	}
	return newResponsesStream(ctx, resp.Body, c.cfg.Model), nil
}

// --- request mapping -----------------------------------------------------

type responsesRequest struct {
	Model           string              `json:"model"`
	Instructions    string              `json:"instructions,omitempty"`
	Input           []any               `json:"input"`
	Tools           []map[string]any    `json:"tools,omitempty"`
	ToolChoice      any                 `json:"tool_choice,omitempty"`
	Reasoning       *responsesReasoning `json:"reasoning,omitempty"`
	Store           bool                `json:"store"`
	Include         []string            `json:"include,omitempty"`
	MaxOutputTokens int                 `json:"max_output_tokens,omitempty"`
	Temperature     *float64            `json:"temperature,omitempty"`
	TopP            *float64            `json:"top_p,omitempty"`
	Stream          bool                `json:"stream"`
}

type responsesReasoning struct {
	Effort  string `json:"effort"`
	Summary string `json:"summary"`
}

func (c *Client) buildResponsesRequest(req *model.Request) ([]byte, error) {
	if c.cfg.Model == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "model not set")
	}
	rr := responsesRequest{
		Model:           c.cfg.Model,
		Instructions:    req.System,
		Store:           false,
		Stream:          true,
		MaxOutputTokens: req.MaxOutputTokens,
		Temperature:     req.Temperature,
		TopP:            req.TopP,
	}
	if req.Thinking != nil {
		rr.Temperature, rr.TopP = nil, nil // reasoning models refuse custom sampling
		rr.Reasoning = &responsesReasoning{
			Effort:  req.Thinking.Effort,
			Summary: "auto",
		}
		rr.Include = []string{"reasoning.encrypted_content"}
	}
	for _, m := range req.Messages {
		rr.Input = append(rr.Input, c.responsesItems(m)...)
	}
	for _, t := range req.Tools {
		params := t.InputSchema
		if len(params) == 0 {
			params = json.RawMessage(`{"type":"object"}`)
		}
		rr.Tools = append(rr.Tools, map[string]any{
			"type":        "function",
			"name":        t.Name,
			"description": t.Description,
			"parameters":  params,
			"strict":      false,
		})
	}
	switch req.ToolChoice {
	case "":
	case "auto", "none", "required":
		rr.ToolChoice = req.ToolChoice
	default:
		rr.ToolChoice = map[string]any{"type": "function", "name": req.ToolChoice}
	}
	return json.Marshal(rr)
}

// responsesItems converts one schema.Message into Responses input items:
// user/assistant text → message items with input_text/output_text,
// images → input_image, tool_use → function_call, tool_result →
// function_call_output, and thinking blocks that carry a verbatim
// reasoning item in ProviderMeta are replayed as-is.
func (c *Client) responsesItems(m schema.Message) []any {
	if m.Role == schema.RoleAssistant {
		return responsesAssistantItems(m)
	}
	return c.responsesUserItems(m)
}

// responsesUserItems emits function_call_output items first, in block
// order, then the user message item with remaining parts — mirroring the
// chat mapping where tool messages must precede the next model turn.
func (c *Client) responsesUserItems(m schema.Message) []any {
	var out []any
	var parts []map[string]any
	for _, b := range m.Content {
		switch b.Type {
		case schema.BlockToolResult:
			out = append(out, map[string]any{
				"type":    "function_call_output",
				"call_id": b.ToolCallID,
				"output":  c.responsesToolOutput(b.Content),
			})
		case schema.BlockText:
			parts = append(parts, map[string]any{
				"type": "input_text", "text": b.Text})
		case schema.BlockAudio, schema.BlockVideo:
			parts = append(parts, map[string]any{"type": "input_text", "text": b.Omitted()})
		case schema.BlockDocument:
			if !c.cfg.Documents {
				parts = append(parts, map[string]any{"type": "input_text", "text": documentNote(b)})
				break
			}
			name := b.Name
			if name == "" {
				name = "document.pdf"
			}
			parts = append(parts, map[string]any{"type": "input_file", "filename": name,
				"file_data": "data:" + b.MediaType + ";base64," + base64.StdEncoding.EncodeToString(b.Data)})
		case schema.BlockImage:
			url, omission := responsesImageURL(b)
			if omission != "" {
				parts = append(parts, map[string]any{"type": "input_text", "text": omission})
			} else {
				parts = append(parts, map[string]any{
					"type": "input_image", "image_url": url})
			}
		}
	}
	if len(parts) > 0 {
		out = append(out, map[string]any{
			"type": "message", "role": "user", "content": parts})
	}
	return out
}

// responsesImageURL returns the image URL to send, or an explicit text
// omission when inline bytes are a GIF OpenAI cannot accept. OpenAI vision
// input supports PNG, JPEG, WebP and non-animated GIF. Sending an animated or
// malformed GIF would make the provider reject the entire request, losing all
// surrounding tool text as well as the image. Remote URLs are passed through:
// the adapter cannot inspect them without introducing a network fetch into a
// request-conversion path.
func responsesImageURL(b schema.Block) (url, omission string) {
	// Prefer a provider-fetchable URL over inline bytes. Some hosts hydrate a
	// block with both representations; the URL is then the authoritative input
	// for the API call, and invalid local bytes must not discard it.
	if b.URL != "" {
		return b.URL, ""
	}
	if len(b.Data) > 0 && b.MediaType == "image/gif" {
		frames, valid := gifImageFrameCount(b.Data)
		if !valid || frames != 1 {
			return "", fmt.Sprintf("[image image/gif (%d bytes) omitted: OpenAI accepts only non-animated GIF image input]", len(b.Data))
		}
	}
	if len(b.Data) > 0 {
		return "data:" + b.MediaType + ";base64," + base64.StdEncoding.EncodeToString(b.Data), ""
	}
	return "", b.Omitted()
}

// gifImageFrameCount counts GIF image descriptors without decoding pixel data.
// Decoding an attacker-controlled animated GIF just to count frames would
// allocate every frame and turn a bounded input file into a much larger memory
// cost. This small structural parser is enough for the adapter's decision:
// exactly one well-formed image frame can go to OpenAI as a non-animated GIF;
// zero, multiple, or malformed frames must degrade to text.
func gifImageFrameCount(data []byte) (frames int, valid bool) {
	if len(data) < 13 || (string(data[:6]) != "GIF87a" && string(data[:6]) != "GIF89a") {
		return 0, false
	}
	pos := 13
	if data[10]&0x80 != 0 { // global color table flag
		pos += 3 * (1 << ((data[10] & 0x07) + 1))
		if pos > len(data) {
			return 0, false
		}
	}
	for pos < len(data) {
		switch data[pos] {
		case 0x2c: // image descriptor
			pos++
			if pos+9 > len(data) {
				return 0, false
			}
			packed := data[pos+8]
			pos += 9
			if packed&0x80 != 0 { // local color table flag
				pos += 3 * (1 << ((packed & 0x07) + 1))
				if pos > len(data) {
					return 0, false
				}
			}
			if pos >= len(data) {
				return 0, false
			}
			pos++ // LZW minimum code size
			var ok bool
			pos, ok = skipGIFSubBlocks(data, pos)
			if !ok {
				return 0, false
			}
			frames++
		case 0x21: // extension introducer, followed by a label and sub-blocks
			if pos+2 > len(data) {
				return 0, false
			}
			pos += 2
			var ok bool
			pos, ok = skipGIFSubBlocks(data, pos)
			if !ok {
				return 0, false
			}
		case 0x3b: // trailer
			return frames, frames > 0
		default:
			return 0, false
		}
	}
	return 0, false
}

func skipGIFSubBlocks(data []byte, pos int) (int, bool) {
	for {
		if pos >= len(data) {
			return 0, false
		}
		n := int(data[pos])
		pos++
		if n == 0 {
			return pos, true
		}
		if pos+n > len(data) {
			return 0, false
		}
		pos += n
	}
}

// responsesToolOutput encodes a tool result in the Responses API's native
// function output shape. Text-only results intentionally remain strings: that
// is the long-standing wire form and keeps ordinary output compact. Once the
// result carries an image or document, however, Responses accepts a list of
// input_text/input_image/input_file parts. Using that list is not merely an
// optimization; it is the only way the model can actually inspect a screenshot
// or file returned by read_file instead of seeing a textual placeholder.
func (c *Client) responsesToolOutput(blocks []schema.Block) any {
	rich := false
	for _, b := range blocks {
		if b.Type == schema.BlockImage || b.Type == schema.BlockDocument {
			rich = true
			break
		}
	}
	if !rich {
		return flattenContent(blocks)
	}
	parts := make([]map[string]any, 0, len(blocks))
	for _, b := range blocks {
		switch b.Type {
		case schema.BlockText:
			if b.Text != "" {
				parts = append(parts, map[string]any{"type": "input_text", "text": b.Text})
			}
		case schema.BlockImage:
			url, omission := responsesImageURL(b)
			if omission != "" {
				parts = append(parts, map[string]any{"type": "input_text", "text": omission})
			} else {
				parts = append(parts, map[string]any{"type": "input_image", "image_url": url})
			}
		case schema.BlockDocument:
			if !c.cfg.Documents {
				parts = append(parts, map[string]any{"type": "input_text", "text": documentNote(b)})
				break
			}
			part := map[string]any{"type": "input_file"}
			if b.Name != "" {
				part["filename"] = b.Name
			}
			if len(b.Data) > 0 {
				part["file_data"] = base64.StdEncoding.EncodeToString(b.Data)
				parts = append(parts, part)
			} else if b.URL != "" {
				part["file_url"] = b.URL
				parts = append(parts, part)
			} else {
				// A document block whose bytes were not materialized cannot be
				// reconstructed by the provider. Degrade to an explicit omission
				// rather than sending an empty file that looks inspectable.
				parts = append(parts, map[string]any{"type": "input_text", "text": b.Omitted()})
			}
		case schema.BlockAudio, schema.BlockVideo:
			parts = append(parts, map[string]any{"type": "input_text", "text": b.Omitted()})
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return parts
}

func responsesAssistantItems(m schema.Message) []any {
	var out []any
	var parts []map[string]any
	flush := func() {
		if len(parts) > 0 {
			out = append(out, map[string]any{
				"type": "message", "role": "assistant", "content": parts})
			parts = nil
		}
	}
	for _, b := range m.Content {
		switch b.Type {
		case schema.BlockText:
			parts = append(parts, map[string]any{
				"type": "output_text", "text": b.Text})
		case schema.BlockThinking:
			// Replay the stored reasoning item verbatim so the provider
			// can verify encrypted_content.
			if raw, ok := b.ProviderMeta[metaReasoning]; ok && len(raw) > 0 {
				flush()
				out = append(out, raw)
			}
		case schema.BlockToolUse:
			flush()
			args := string(b.Input)
			if args == "" {
				args = "{}"
			}
			out = append(out, map[string]any{
				"type":      "function_call",
				"call_id":   b.ToolCallID,
				"name":      b.ToolName,
				"arguments": args,
			})
		default:
			// redacted_thinking cannot be replayed; drop.
		}
	}
	flush()
	return out
}

// --- response streaming --------------------------------------------------

// respItem is one output item in a Responses stream.
type respItem struct {
	ID     string `json:"id"`
	Type   string `json:"type"` // message | function_call | reasoning | function_call_output
	CallID string `json:"call_id"`
	Name   string `json:"name"`
	// function_call
	Arguments string `json:"arguments"`
	// message
	Content []struct {
		Type string `json:"type"` // output_text | refusal
		Text string `json:"text"`
	} `json:"content"`
	// reasoning
	Summary []struct {
		Type string `json:"type"` // summary_text
		Text string `json:"text"`
	} `json:"summary"`
}

// respEvent is one SSE data payload of a Responses stream.
type respEvent struct {
	Type         string          `json:"type"`
	Item         json.RawMessage `json:"item"`
	Delta        string          `json:"delta"`
	ItemID       string          `json:"item_id"`
	OutputIndex  int             `json:"output_index"`
	ContentIndex int             `json:"content_index"`
	SummaryIndex int             `json:"summary_index"`
	Code         string          `json:"code"`
	Message      string          `json:"message"`
	Response     *respObject     `json:"response"`
}

// respObject is the response resource carried by terminal events.
type respObject struct {
	ID     string `json:"id"`
	Model  string `json:"model"`
	Status string `json:"status"` // completed | incomplete | failed | cancelled
	Error  *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	IncompleteDetails *struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
	Usage *struct {
		InputTokens  int64 `json:"input_tokens"`
		OutputTokens int64 `json:"output_tokens"`
		InputDetails *struct {
			CachedTokens int64 `json:"cached_tokens"`
		} `json:"input_tokens_details"`
		OutputDetails *struct {
			ReasoningTokens int64 `json:"reasoning_tokens"`
		} `json:"output_tokens_details"`
	} `json:"usage"`
}

// itemState tracks one output item while streaming.
type itemState struct {
	typ    string
	idx    int // assigned content block index
	raw    json.RawMessage
	text   bytes.Buffer
	args   bytes.Buffer
	think  bytes.Buffer
	part   int // summary part being streamed (reasoning)
	callID string
	name   string
	done   bool
}

type responsesStream struct {
	ctx  context.Context
	body io.Closer
	rd   *sse.Reader

	queue []model.StreamEvent
	items map[int]*itemState // by output_index
	order []int              // output_index in arrival order

	msg    *schema.Message
	usage  *schema.Usage
	finish string
	seen   bool // response.completed seen
	done   bool
	err    error
}

func newResponsesStream(ctx context.Context, body io.ReadCloser, fallbackModel string) *responsesStream {
	return &responsesStream{
		ctx:   ctx,
		body:  body,
		rd:    sse.NewReader(body),
		msg:   &schema.Message{Role: schema.RoleAssistant, Model: fallbackModel},
		items: map[int]*itemState{},
	}
}

func (s *responsesStream) Close() error { return s.body.Close() }

// Recv returns the next stream event.
func (s *responsesStream) Recv() (model.StreamEvent, error) {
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
					"responses stream ended without response.completed")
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
func (s *responsesStream) handle(ev sse.Event) bool {
	var re respEvent
	if err := json.Unmarshal([]byte(ev.Data), &re); err != nil {
		s.err = schema.Wrap(err, schema.CodeInvalidOutput, "bad responses event")
		return false
	}
	switch re.Type {
	case "response.created", "response.in_progress":
		if re.Response != nil {
			s.msg.ID = re.Response.ID
			if re.Response.Model != "" {
				s.msg.Model = re.Response.Model
			}
		}
	case "response.output_item.added":
		it := s.itemFor(re.OutputIndex)
		var item respItem
		if err := json.Unmarshal(re.Item, &item); err == nil {
			it.typ = item.Type
			it.callID = item.CallID
			it.name = item.Name
		}
	case "response.output_text.delta":
		it := s.itemFor(re.OutputIndex)
		it.text.WriteString(re.Delta)
		s.queue = append(s.queue, model.StreamEvent{
			Type: model.EventTextDelta, Index: it.idx, Delta: re.Delta})
	case "response.reasoning_summary_text.delta":
		it := s.itemFor(re.OutputIndex)
		delta := re.Delta
		if it.think.Len() > 0 && re.SummaryIndex != it.part {
			delta = "\n" + delta // summary parts are joined by newlines, as in the done item
		}
		it.part = re.SummaryIndex
		it.think.WriteString(delta)
		s.queue = append(s.queue, model.StreamEvent{
			Type: model.EventThinkingDelta, Index: it.idx, Delta: delta})
	case "response.function_call_arguments.delta":
		it := s.itemFor(re.OutputIndex)
		it.args.WriteString(re.Delta)
		s.queue = append(s.queue, model.StreamEvent{
			Type:       model.EventToolCallDelta,
			Index:      it.idx,
			ToolCallID: it.callID,
			ToolName:   it.name,
			Delta:      re.Delta,
		})
	case "response.output_item.done":
		s.onItemDone(re)
	case "response.completed", "response.incomplete":
		return s.onCompleted(re)
	case "response.failed", "response.cancelled":
		s.err = respError(re)
		return true
	case "error":
		s.err = schema.Errorf(schema.CodeProviderUnavailable,
			"responses stream error %s: %s", re.Code, re.Message)
		return true
	default:
		// Unknown event kinds are ignored for forward compatibility.
	}
	return false
}

// itemFor returns the state for output_index, allocating it (with a
// content block index) on first sight.
func (s *responsesStream) itemFor(outputIndex int) *itemState {
	it, ok := s.items[outputIndex]
	if !ok {
		it = &itemState{idx: len(s.order)}
		s.items[outputIndex] = it
		s.order = append(s.order, outputIndex)
	}
	return it
}

// onItemDone captures the authoritative item payload.
func (s *responsesStream) onItemDone(re respEvent) {
	it := s.itemFor(re.OutputIndex)
	it.done = true
	it.raw = re.Item
	var item respItem
	if err := json.Unmarshal(re.Item, &item); err != nil {
		return
	}
	it.typ = item.Type
	switch item.Type {
	case "function_call":
		it.callID = item.CallID
		it.name = item.Name
		if item.Arguments != "" {
			it.args.Reset()
			it.args.WriteString(item.Arguments)
		}
	case "reasoning":
		if it.think.Len() > 0 {
			break // streamed already: the deltas are the summary
		}
		for _, p := range item.Summary {
			if p.Type == "summary_text" && p.Text != "" {
				if it.think.Len() > 0 {
					it.think.WriteByte('\n')
				}
				it.think.WriteString(p.Text)
			}
		}
	case "message":
		for _, p := range item.Content {
			if p.Type == "output_text" && it.text.Len() == 0 {
				it.text.WriteString(p.Text)
			}
		}
	}
}

// onCompleted finalizes the message from response.completed/incomplete.
func (s *responsesStream) onCompleted(re respEvent) bool {
	s.seen = true
	resp := re.Response
	if resp == nil {
		s.err = schema.Errorf(schema.CodeProviderUnavailable,
			"%s without response object", re.Type)
		return true
	}
	s.msg.ID = resp.ID
	if resp.Model != "" {
		s.msg.Model = resp.Model
	}
	if resp.Usage != nil {
		u := &schema.Usage{
			Known:        true,
			OutputTokens: resp.Usage.OutputTokens,
		}
		if resp.Usage.InputDetails != nil {
			u.CacheReadTokens = resp.Usage.InputDetails.CachedTokens
		}
		// responses input_tokens likewise includes cached input.
		u.InputTokens = resp.Usage.InputTokens - u.CacheReadTokens
		if u.InputTokens < 0 {
			u.InputTokens = 0
		}
		if resp.Usage.OutputDetails != nil {
			u.ReasoningTokens = resp.Usage.OutputDetails.ReasoningTokens
		}
		s.usage = u
	}
	if resp.Status == "failed" || resp.Error != nil {
		s.err = respError(re)
		return true
	}
	s.finish = schema.StopEndTurn
	if resp.Status == "incomplete" {
		if resp.IncompleteDetails != nil &&
			resp.IncompleteDetails.Reason == "max_output_tokens" {
			s.finish = schema.StopMaxTokens
		}
	}
	return s.finalize()
}

// finalize assembles the message content blocks in output order.
func (s *responsesStream) finalize() bool {
	var blocks []schema.Block
	hasCall := false
	for _, oi := range s.order {
		it := s.items[oi]
		typ := it.typ
		if typ == "" {
			// Items seen only via deltas (no added/done) are inferred
			// from what they accumulated.
			switch {
			case it.args.Len() > 0 || it.callID != "":
				typ = "function_call"
			case it.think.Len() > 0:
				typ = "reasoning"
			case it.text.Len() > 0:
				typ = "message"
			}
		}
		switch typ {
		case "reasoning":
			b := schema.Block{Type: schema.BlockThinking,
				Thinking: it.think.String()}
			if len(it.raw) > 0 {
				b.ProviderMeta = map[string]json.RawMessage{
					metaReasoning: append(json.RawMessage(nil), it.raw...)}
			}
			blocks = append(blocks, b)
		case "function_call":
			raw := it.args.Bytes()
			if len(raw) == 0 {
				raw = []byte("{}")
			}
			var v any
			if err := json.Unmarshal(raw, &v); err != nil {
				s.err = schema.Wrap(err, schema.CodeInvalidOutput,
					"function_call arguments are not valid JSON: %s",
					clip.Bytes(string(raw), 200))
				return true
			}
			blocks = append(blocks, schema.Block{
				Type:       schema.BlockToolUse,
				ToolCallID: it.callID,
				ToolName:   it.name,
				Input:      json.RawMessage(raw),
			})
			hasCall = true
		case "message":
			if it.text.Len() > 0 {
				blocks = append(blocks, schema.Block{
					Type: schema.BlockText, Text: it.text.String()})
			}
		}
	}
	if hasCall && s.finish == schema.StopEndTurn {
		s.finish = schema.StopToolUse
	}
	s.msg.Content = blocks
	model.TagMessageThinking(s.msg, model.WireOpenAIResponse)
	s.msg.StopReason = s.finish
	if s.usage != nil {
		s.msg.Usage = s.usage
	} else {
		s.msg.Usage = &schema.Usage{Known: false}
	}
	if s.msg.CreatedAt.IsZero() {
		s.msg.CreatedAt = time.Now()
	}
	return true
}

// respError maps a failed/incomplete response object or an error event
// into a schema error.
func respError(re respEvent) error {
	msg := re.Message
	code := re.Code
	if re.Response != nil && re.Response.Error != nil {
		if re.Response.Error.Message != "" {
			msg = re.Response.Error.Message
		}
		if re.Response.Error.Code != "" {
			code = re.Response.Error.Code
		}
	}
	if msg == "" {
		msg = "responses request failed"
	}
	switch code {
	case "rate_limit_exceeded", "rate_limit":
		return schema.Errorf(schema.CodeRateLimited, "%s", msg)
	case "invalid_prompt", "invalid_input", "invalid_request":
		return schema.Errorf(schema.CodeInvalidInput, "%s", msg)
	default:
		return schema.Errorf(schema.CodeProviderUnavailable, "%s: %s", code, msg)
	}
}
