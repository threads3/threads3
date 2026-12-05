package serve

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"net/http"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

type aguiMessage struct {
	ID         string            `json:"id,omitempty"`
	Role       string            `json:"role"`
	Content    json.RawMessage   `json:"content"`
	ToolCalls  []json.RawMessage `json:"toolCalls,omitempty"`
	ToolCallID string            `json:"toolCallId,omitempty"`
}

type aguiRunInput struct {
	ThreadID       string            `json:"threadId"`
	RunID          string            `json:"runId"`
	ParentRunID    string            `json:"parentRunId,omitempty"`
	State          any               `json:"state,omitempty"`
	Messages       []aguiMessage     `json:"messages"`
	Tools          []json.RawMessage `json:"tools,omitempty"`
	Context        []json.RawMessage `json:"context,omitempty"`
	ForwardedProps any               `json:"forwardedProps,omitempty"`
}

func aguiText(raw json.RawMessage, role string) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text, nil
	}
	if role != "user" {
		return "", errBadRequest(role + " content must be text")
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return "", errBadRequest("user content must be text or text input parts")
	}
	for _, part := range parts {
		if part.Type != "text" {
			return "", errBadRequest("only text input content is supported")
		}
		text += part.Text
	}
	return text, nil
}

type aguiTranscriptMessage struct {
	role string
	text string
}

func aguiTranscript(in []aguiMessage) ([]aguiTranscriptMessage, error) {
	out := make([]aguiTranscriptMessage, 0, len(in))
	for _, m := range in {
		switch m.Role {
		case "system", "developer":
			// Server-side agent definitions own system instructions.
			continue
		case "user", "assistant":
		case "tool":
			// Server-side tool results are authoritative in the thread log.
			continue
		default:
			return nil, errBadRequest("activity and reasoning input messages are unsupported")
		}
		text, err := aguiText(m.Content, m.Role)
		if err != nil {
			return nil, err
		}
		if text == "" {
			continue
		}
		out = append(out, aguiTranscriptMessage{role: m.Role, text: text})
	}
	return out, nil
}

func schemaTranscriptText(m schema.Message) string {
	text := ""
	for _, b := range m.Content {
		if b.Type == schema.BlockText {
			text += b.Text
		}
	}
	return text
}

func aguiInputMessages(ctx context.Context, store log.Store, thread string, in []aguiMessage) ([]schema.Message, error) {
	for i := len(in) - 1; i >= 0; i-- {
		if in[i].Role != "user" {
			continue
		}
		text, err := aguiText(in[i].Content, in[i].Role)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(text) == "" {
			return nil, errBadRequest("user input must not be empty")
		}
		break
	}
	incoming, err := aguiTranscript(in)
	if err != nil {
		return nil, err
	}
	if len(incoming) == 0 {
		return nil, errBadRequest("messages must include a user or assistant message")
	}
	var existing []aguiTranscriptMessage
	h, err := store.Open(ctx, thread, log.ReadOnly)
	if err == nil {
		entries, readErr := h.Read(ctx, 0, 0)
		closeErr := h.Close()
		if readErr != nil {
			return nil, readErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		for _, e := range entries {
			var m schema.Message
			switch {
			case log.Message.Is(e):
				decoded, decodeErr := log.Message.Decode(e)
				if decodeErr != nil {
					return nil, decodeErr
				}
				m = decoded
			case log.Injected.Is(e):
				decoded, decodeErr := log.Injected.Decode(e)
				if decodeErr != nil {
					return nil, decodeErr
				}
				m = decoded.Message
			default:
				continue
			}
			if (m.Role == schema.RoleUser || m.Role == schema.RoleAssistant) && schemaTranscriptText(m) != "" {
				existing = append(existing, aguiTranscriptMessage{role: string(m.Role), text: schemaTranscriptText(m)})
			}
		}
	} else if !errors.Is(err, log.ErrNotFound) {
		return nil, err
	}
	prefix := 0
	for prefix < len(existing) && prefix < len(incoming) && existing[prefix] == incoming[prefix] {
		prefix++
	}
	completeTranscriptPrefix := prefix == len(incoming)
	if len(existing) != 0 && prefix != len(existing) && !completeTranscriptPrefix {
		return nil, errConflict("agui message history does not match the authoritative thread")
	}
	newer := incoming[prefix:]
	if len(newer) == 0 {
		// A transport retry may arrive before the client has incorporated the
		// assistant events into its transcript. Re-submit the logical input with
		// the same run key; the agent core deduplicates it. A new run id with no
		// new messages remains a protocol error, but it is safer to let the core
		// order it as a repeated user turn than to guess here.
		for i := len(incoming) - 1; i >= 0; i-- {
			if incoming[i].role == "user" {
				newer = incoming[i : i+1]
				break
			}
		}
		if len(newer) == 0 {
			return nil, errBadRequest("messages contain no user input")
		}
	}
	out := make([]schema.Message, 0, len(newer))
	for _, m := range newer {
		role := schema.RoleUser
		if m.role == "assistant" {
			role = schema.RoleAssistant
		}
		out = append(out, schema.Message{Role: role, Content: []schema.Block{{Type: schema.BlockText, Text: m.text}}})
	}
	if out[len(out)-1].Role != schema.RoleUser || strings.TrimSpace(schemaTranscriptText(out[len(out)-1])) == "" {
		return nil, errBadRequest("new input must end with a non-empty user message")
	}
	return out, nil
}

func aguiEmptyState(v any) bool {
	if v == nil {
		return true
	}
	m, ok := v.(map[string]any)
	return ok && len(m) == 0
}

func (s *Server) handleAGUI(w http.ResponseWriter, r *http.Request) {
	agentName := r.PathValue("agent")
	var req aguiRunInput
	if !decodeResponses(w, r, &req) {
		return
	}
	if req.ThreadID == "" || req.RunID == "" {
		writeErr(w, errBadRequest("threadId and runId are required"))
		return
	}
	if len(req.Tools) != 0 {
		writeErr(w, errBadRequest("client-provided tools are unsupported"))
		return
	}
	if len(req.Context) != 0 || !aguiEmptyState(req.State) {
		writeErr(w, errBadRequest("client context and state injection are unsupported"))
		return
	}
	if !s.authorizeThreadID(w, r, req.ThreadID) {
		return
	}
	msgs, err := aguiInputMessages(r.Context(), s.cfg.Store, req.ThreadID, req.Messages)
	if err != nil {
		writeErr(w, err)
		return
	}
	if _, ok := s.cfg.Agents.Factory(agentName); !ok {
		writeErr(w, errNotFound("agent"))
		return
	}
	if _, err := s.threadAgent(r.Context(), req.ThreadID, agentName); err != nil {
		if !errors.Is(err, log.ErrNotFound) {
			writeErr(w, err)
			return
		}
		tenant, user := s.protocolPrincipal(r)
		if s.cfg.Auth != nil && !strings.HasPrefix(req.ThreadID, tenant+"/"+user+"/") {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "serve: thread not found"})
			return
		}
		h, createErr := s.cfg.Store.Create(r.Context(), log.Header{ID: req.ThreadID, Meta: map[string]string{"agent": agentName}})
		if createErr != nil {
			writeErr(w, createErr)
			return
		}
		_ = h.Close()
	}
	tenant, _ := s.protocolPrincipal(r)
	quota, err := s.admitQuota(r.Context(), tenant, agentName, req.ThreadID)
	if err != nil {
		writeErr(w, err)
		return
	}
	tokens := int64(0)
	defer func() { quota.Done(tokens) }()
	a, err := s.agent(r.Context(), agentName)
	if err != nil {
		writeErr(w, err)
		return
	}
	result := writeAGUISSE(w, a.Stream(r.Context(), req.ThreadID, agent.Input{Key: req.RunID, Messages: msgs}), req)
	tokens = runTokens(&Run{Result: result})
}

func aguiEvent(w http.ResponseWriter, typ string, v map[string]any) {
	v["type"] = typ
	if _, ok := v["timestamp"]; !ok {
		v["timestamp"] = time.Now().UnixMilli()
	}
	writeRawSSE(w, "", v)
}

func writeAGUISSE(w http.ResponseWriter, seq iter.Seq2[agent.Event, error], req aguiRunInput) *agent.Result {
	fl, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, errBadRequest("streaming unsupported"))
		return nil
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	aguiEvent(w, "RUN_STARTED", map[string]any{"threadId": req.ThreadID, "runId": req.RunID, "input": req})
	var result *agent.Result
	openMessage := ""
	closeMessage := func() {
		if openMessage != "" {
			aguiEvent(w, "TEXT_MESSAGE_END", map[string]any{"messageId": openMessage})
			openMessage = ""
		}
	}
	for ev, err := range seq {
		if ev.Kind == agent.EventResult {
			result = ev.Result
		}
		if err != nil {
			closeMessage()
			aguiEvent(w, "RUN_ERROR", map[string]any{"threadId": req.ThreadID, "runId": req.RunID, "message": err.Error()})
			fl.Flush()
			return result
		}
		switch ev.Kind {
		case agent.EventTextDelta:
			if openMessage == "" {
				openMessage = id.New("msg")
				aguiEvent(w, "TEXT_MESSAGE_START", map[string]any{"messageId": openMessage, "role": "assistant"})
			}
			aguiEvent(w, "TEXT_MESSAGE_CONTENT", map[string]any{"messageId": openMessage, "delta": ev.Delta})
		case agent.EventToolStart:
			if ev.Tool == nil {
				continue
			}
			closeMessage()
			base := map[string]any{"toolCallId": ev.Tool.ID, "toolCallName": ev.Tool.Name}
			aguiEvent(w, "TOOL_CALL_START", base)
			if len(ev.Tool.Input) != 0 {
				args := map[string]any{"toolCallId": ev.Tool.ID, "delta": string(ev.Tool.Input)}
				aguiEvent(w, "TOOL_CALL_ARGS", args)
			}
			aguiEvent(w, "TOOL_CALL_END", map[string]any{"toolCallId": ev.Tool.ID})
		case agent.EventToolResult:
			if ev.Tool == nil {
				continue
			}
			aguiEvent(w, "TOOL_CALL_RESULT", map[string]any{"toolCallId": ev.Tool.ID, "content": ev.Tool.Output})
		case agent.EventMessage:
			if ev.Message != nil && ev.Message.Role == schema.RoleAssistant {
				closeMessage()
			}
		}
	}
	closeMessage()
	out := map[string]any{"threadId": req.ThreadID, "runId": req.RunID}
	if result != nil {
		out["result"] = map[string]any{"status": string(result.Status)}
	}
	aguiEvent(w, "RUN_FINISHED", out)
	fl.Flush()
	return result
}
