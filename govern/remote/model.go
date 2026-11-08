package remote

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

// Bind returns m ready for a chain: a middleware with model hooks also
// declares that it uses state (its responses are recorded there and
// reused for the same delivery), one without does not pay for it.
func Bind(m *Middleware) runtime.Middleware {
	for _, h := range []string{HookBeforeAgent, HookBeforeModel} {
		if m.hooked(h) {
			return stateful{m}
		}
	}
	return m
}

type stateful struct{ *Middleware }

func (stateful) UsesState() {}

// Inner returns the protocol middleware behind a Bind or Agentkit result
// (through Grant / Restrict wrappers).
func Inner(mw any) (*Middleware, bool) {
	switch v := mw.(type) {
	case runtime.Middleware:
		if a, ok := v.(agentkit.Middleware); ok {
			if r, ok := agentkit.Unwrap(a).(*akRemote); ok {
				return r.m, true
			}
		}
		switch u := runtime.Unwrap(v).(type) {
		case *Middleware:
			return u, true
		case stateful:
			return u.Middleware, true
		}
	}
	return nil, false
}

// ——— request data ———

type wireBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Tool      string          `json:"tool,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	Result    string          `json:"result,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
	MediaType string          `json:"media_type,omitempty"`
	Bytes     int             `json:"bytes,omitempty"`
}

type wireMessage struct {
	Seq     int64       `json:"seq"`
	Role    string      `json:"role"`
	Content []wireBlock `json:"content"`
}

func (m *Middleware) parts() []string {
	if len(m.Spec.Scope.MessageParts) == 0 {
		return []string{"text"}
	}
	return m.Spec.Scope.MessageParts
}

// history is the stored context with seqs (the request's messages when
// the engine set none — tests, debugging).
func history(c *runtime.ModelCall) []runtime.HistoryMessage {
	if h := c.History(); len(h) > 0 {
		return h
	}
	var out []runtime.HistoryMessage
	if c.Request != nil {
		for i, msg := range c.Request.Messages {
			out = append(out, runtime.HistoryMessage{Seq: int64(i + 1), Message: msg})
		}
	}
	return out
}

func userText(msg schema.Message) bool {
	if msg.Role != schema.RoleUser {
		return false
	}
	for _, b := range msg.Content {
		if b.Type == schema.BlockText {
			return true
		}
	}
	return false
}

// selectMessages applies the scope's message window.
func (m *Middleware) selectMessages(h []runtime.HistoryMessage) []runtime.HistoryMessage {
	w, _ := messageWindow(m.Spec.Scope.Messages)
	switch {
	case w == 0:
		return nil
	case w == -1:
		return h
	case w == -2 || w == -3:
		for i := len(h) - 1; i >= 0; i-- {
			if userText(h[i].Message) {
				if w == -2 {
					return h[i : i+1]
				}
				return h[i:]
			}
		}
		return nil
	case w < len(h):
		return h[len(h)-w:]
	}
	return h
}

// messagesData renders history for the wire within the scope; cut
// reports truncation.
func (m *Middleware) messagesData(h []runtime.HistoryMessage) (out []wireMessage, cut bool) {
	parts := m.parts()
	want := func(p string) bool { return slices.Contains(parts, p) }
	for _, hm := range m.selectMessages(h) {
		wm := wireMessage{Seq: hm.Seq, Role: string(hm.Message.Role), Content: []wireBlock{}}
		for _, b := range hm.Message.Content {
			switch b.Type {
			case schema.BlockText:
				if want("text") {
					t, c := m.text(b.Text)
					cut = cut || c
					wm.Content = append(wm.Content, wireBlock{Type: "text", Text: t})
				}
			case schema.BlockToolUse:
				if want("tool_calls") {
					in, c := m.text(string(b.Input))
					cut = cut || c
					wb := wireBlock{Type: "tool_call", Tool: b.ToolName}
					if c {
						wb.Text = in
					} else {
						wb.Input = b.Input
					}
					wm.Content = append(wm.Content, wb)
				}
			case schema.BlockToolResult:
				if want("tool_results") {
					var sb strings.Builder
					for _, sub := range b.Content {
						sb.WriteString(sub.Text)
					}
					t, c := m.text(sb.String())
					cut = cut || c
					wm.Content = append(wm.Content, wireBlock{Type: "tool_result", Result: t, IsError: b.IsError})
				}
			case schema.BlockImage:
				if want("images") {
					wm.Content = append(wm.Content, wireBlock{Type: "image", MediaType: b.MediaType, Bytes: len(b.Data)})
				}
			}
		}
		out = append(out, wm)
	}
	return out, cut
}

// modelData is the data of before_agent / before_model.
func (m *Middleware) modelData(c *runtime.ModelCall) map[string]any {
	data := map[string]any{"turn": c.Turn, "model": c.Definition.Model}
	var omitted []string
	cut := false
	if msgs, cm := m.messagesData(history(c)); m.Spec.Scope.Messages != "" && m.Spec.Scope.Messages != "none" {
		data["messages"], cut = msgs, cm
	} else {
		omitted = append(omitted, "messages")
	}
	if m.Spec.Scope.System && c.Request != nil {
		t, cs := m.text(c.Request.System)
		data["system"], cut = t, cut || cs
	} else {
		omitted = append(omitted, "system")
	}
	switch m.Spec.Scope.Tools {
	case "names", "specs":
		var names []string
		var specs []model.ToolDef
		if c.Request != nil {
			for _, d := range c.Request.Tools {
				names = append(names, d.Name)
				specs = append(specs, d)
			}
		}
		if m.Spec.Scope.Tools == "names" {
			data["tools"] = names
		} else {
			data["tools"] = specs
		}
	default:
		omitted = append(omitted, "tools")
	}
	if len(omitted) > 0 {
		data["omitted"] = omitted
	}
	if cut {
		data["truncated"] = true
	}
	return data
}

// ——— before_agent / before_model ———

type foldDecision struct {
	Through int64  `json:"through"`
	Summary string `json:"summary"`
}

type modelDecision struct {
	AppendSystem string        `json:"append_system,omitempty"`
	RemoveTools  []string      `json:"remove_tools,omitempty"`
	Finish       *string       `json:"finish,omitempty"`
	RouteModel   string        `json:"route_model,omitempty"`
	FoldHistory  *foldDecision `json:"fold_history,omitempty"`
}

const maxAppendSystem = 4000

// BeforeAgent runs once per run, before its first model call.
func (m *Middleware) BeforeAgent(ctx context.Context, c *runtime.ModelCall) error {
	return m.prepare(ctx, HookBeforeAgent, c)
}

// BeforeModel runs before the model calls its frequency selects.
func (m *Middleware) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	if !m.Spec.Frequency.Due(c.Turn) {
		return nil
	}
	return m.prepare(ctx, HookBeforeModel, c)
}

// prepare asks the service and applies its decision through the
// ModelCall's own operations, so the engine's permission checks
// (finish_run, route_model, history_edit) apply to it like to any
// middleware.
func (m *Middleware) prepare(ctx context.Context, hook string, c *runtime.ModelCall) error {
	if !m.hooked(hook) {
		return nil
	}
	var dec modelDecision
	note, took, err := m.exchange(ctx, hook, RunRef{c.RunID, c.TaskID}, fmt.Sprint(c.Turn), m.modelData(c), &dec, c.State)
	if err != nil {
		return err
	}
	c.Note(m.Spec.ID, callNote(took, note))
	if n := len([]rune(dec.AppendSystem)); n > maxAppendSystem {
		return fmt.Errorf("append_system 超过 %d 字", maxAppendSystem)
	}
	if dec.FoldHistory != nil && strings.TrimSpace(dec.FoldHistory.Summary) == "" {
		return errors.New("fold_history 缺少 summary")
	}
	if dec.AppendSystem != "" && c.Request != nil {
		block := "<!-- 外部中间件 " + m.Spec.ID + " -->\n" + dec.AppendSystem
		if c.Request.System == "" {
			c.Request.System = block
		} else {
			c.Request.System += "\n\n" + block
		}
	}
	if len(dec.RemoveTools) > 0 && c.Request != nil {
		kept := c.Request.Tools[:0:0]
		for _, d := range c.Request.Tools {
			if !slices.Contains(dec.RemoveTools, d.Name) {
				kept = append(kept, d)
			}
		}
		c.Request.Tools = kept
		if len(kept) == 0 {
			c.Request.ToolChoice = "none"
		}
	}
	if dec.RouteModel != "" {
		c.UseModel(m.Spec.ID, dec.RouteModel)
	}
	if dec.FoldHistory != nil {
		c.ProposeHistoryEdit(m.Spec.ID, runtime.HistoryEdit{ThroughSeq: dec.FoldHistory.Through,
			Summary: dec.FoldHistory.Summary, Reason: "external middleware " + m.Spec.ID})
	}
	if dec.Finish != nil {
		c.Finish(m.Spec.ID, *dec.Finish)
	}
	return nil
}

// callNote is the trace note of one model-hook exchange.
func callNote(took time.Duration, note string) string {
	s := fmt.Sprintf("外部调用 %d ms", took.Milliseconds())
	if took == 0 {
		s = "复用已记录的响应"
	}
	if note != "" {
		s += "：" + note
	}
	return s
}

// ——— after_model ———

type replyDecision struct {
	Verdict     string  `json:"verdict,omitempty"` // accept | retry
	Feedback    string  `json:"feedback,omitempty"`
	ReplaceText *string `json:"replace_text,omitempty"`
}

// AfterModel lets the service accept, send back or rewrite a reply before
// it is stored. Edits go through the engine's after_model diff check
// (edit_reply), sending back through ModelCall.Retry (reject_reply).
func (m *Middleware) AfterModel(ctx context.Context, c *runtime.ModelCall, msg *schema.Message) error {
	if !m.hooked(HookAfterModel) || !m.Spec.Frequency.Due(c.Turn) {
		return nil
	}
	var text strings.Builder
	var calls []wireBlock
	for _, b := range msg.Content {
		switch b.Type {
		case schema.BlockText:
			text.WriteString(b.Text)
		case schema.BlockToolUse:
			wb := wireBlock{Type: "tool_call", Tool: b.ToolName}
			if m.Spec.Scope.ToolInput {
				wb.Input = b.Input
			}
			calls = append(calls, wb)
		}
	}
	reply, cut := m.text(text.String())
	data := map[string]any{"turn": c.Turn, "reply": reply, "tool_calls": calls}
	if msgs, cm := m.messagesData(history(c)); m.Spec.Scope.Messages != "" && m.Spec.Scope.Messages != "none" {
		data["messages"], cut = msgs, cut || cm
	}
	if cut {
		data["truncated"] = true
	}
	var dec replyDecision
	note, took, err := m.exchange(ctx, HookAfterModel, RunRef{c.RunID, c.TaskID}, fmt.Sprint(c.Turn), data, &dec, nil)
	if err != nil {
		return err
	}
	c.Note(m.Spec.ID, callNote(took, note))
	switch dec.Verdict {
	case "", "accept":
	case "retry":
		fb := strings.TrimSpace(dec.Feedback)
		if fb == "" {
			return errors.New("retry 缺少 feedback")
		}
		c.Retry(m.Spec.ID, clip(fb, 2000))
	default:
		return fmt.Errorf("verdict %q 不合法（accept / retry）", dec.Verdict)
	}
	if dec.ReplaceText != nil {
		out := make([]schema.Block, 0, len(msg.Content))
		replaced := false
		for _, b := range msg.Content {
			if b.Type == schema.BlockText {
				if !replaced {
					out = append(out, schema.Block{Type: schema.BlockText, Text: clip(*dec.ReplaceText, 64<<10)})
					replaced = true
				}
				continue
			}
			out = append(out, b)
		}
		if !replaced {
			out = append([]schema.Block{{Type: schema.BlockText, Text: clip(*dec.ReplaceText, 64<<10)}}, out...)
		}
		msg.Content = out
	}
	return nil
}

// ——— prepare_tool_call ———

type inputDecision struct {
	Input json.RawMessage `json:"input,omitempty"`
}

// PrepareToolCall lets the service rewrite a proposed call's input before
// guards, policy and approval (the engine requires prepare_tool_input).
func (m *Middleware) PrepareToolCall(ctx context.Context, c *runtime.ToolCall) (json.RawMessage, error) {
	if !m.hooked(HookPrepareToolCall) {
		return nil, nil
	}
	var dec inputDecision
	_, _, err := m.exchange(ctx, HookPrepareToolCall, RunRef{c.RunID, c.TaskID}, c.CallID, m.toolData(c), &dec, nil)
	if err != nil {
		return nil, err
	}
	if len(dec.Input) == 0 {
		return nil, nil
	}
	return dec.Input, nil
}
