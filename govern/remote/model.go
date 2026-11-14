package remote

import (
	"context"
	"encoding/json"
	"github.com/threads3/framework/i18n"
	"github.com/threads3/framework/tool"
	"slices"
	"strings"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

// Inner returns the protocol middleware behind an Agentkit result
// (through Restrict / WithPlacement wrappers).
func Inner(mw agentkit.Middleware) (*Middleware, bool) {
	if r, ok := agentkit.Unwrap(mw).(*akRemote); ok {
		return r.m, true
	}
	return nil, false
}

// ModelView is what the model hooks describe: the model call number of the
// run, the model, the request's system prompt and tools, the context.
type ModelView struct {
	RunID, TaskID string
	Turn          int
	Model         string
	System        string
	Tools         []model.ToolDef
	History       []runtime.HistoryMessage
}

// ToolCall is the call a tool hook judges.
type ToolCall struct {
	RunID, TaskID, CallID string
	Spec                  tool.Spec
	Input                 json.RawMessage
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
func (m *Middleware) modelData(c ModelView) map[string]any {
	data := map[string]any{"turn": c.Turn, "model": c.Model}
	var omitted []string
	cut := false
	if msgs, cm := m.messagesData(c.History); m.Spec.Scope.Messages != "" && m.Spec.Scope.Messages != "none" {
		data["messages"], cut = msgs, cm
	} else {
		omitted = append(omitted, "messages")
	}
	if m.Spec.Scope.System {
		t, cs := m.text(c.System)
		data["system"], cut = t, cut || cs
	} else {
		omitted = append(omitted, "system")
	}
	switch m.Spec.Scope.Tools {
	case "names", "specs":
		var names []string
		var specs []model.ToolDef
		for _, d := range c.Tools {
			names = append(names, d.Name)
			specs = append(specs, d)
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

// callNote is the trace note of one model-hook exchange.
func callNote(took time.Duration, note string) string {
	s := i18n.Sprintf("external call %d ms", took.Milliseconds())
	if took == 0 {
		s = i18n.T("reused the recorded response")
	}
	if note != "" {
		s += ": " + note
	}
	return s
}

// ——— after_model ———

type replyDecision struct {
	Verdict     string  `json:"verdict,omitempty"` // accept | retry
	Feedback    string  `json:"feedback,omitempty"`
	ReplaceText *string `json:"replace_text,omitempty"`
}

// ——— prepare_tool_call ———

type inputDecision struct {
	Input json.RawMessage `json:"input,omitempty"`
}

// PrepareToolCall lets the service rewrite a proposed call's input before
// guards, policy and approval (the engine requires prepare_tool_input).
func (m *Middleware) PrepareToolCall(ctx context.Context, c *ToolCall) (json.RawMessage, error) {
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
