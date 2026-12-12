package serve

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

type responseThreadRef struct {
	Thread string `json:"thread"`
	Run    string `json:"run,omitempty"`
}

func encodeResponseID(thread, run string) string {
	raw, _ := json.Marshal(responseThreadRef{Thread: thread, Run: run})
	return "resp_" + base64.RawURLEncoding.EncodeToString(raw)
}

func decodeResponseID(v string) (responseThreadRef, error) {
	var ref responseThreadRef
	if !strings.HasPrefix(v, "resp_") {
		return ref, errBadRequest("invalid previous_response_id")
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(v, "resp_"))
	if err != nil || json.Unmarshal(raw, &ref) != nil || ref.Thread == "" {
		return ref, errBadRequest("invalid previous_response_id")
	}
	return ref, nil
}

type responsesCreateRequest struct {
	Model              string          `json:"model"`
	Input              json.RawMessage `json:"input"`
	PreviousResponseID string          `json:"previous_response_id,omitempty"`
	Stream             bool            `json:"stream,omitempty"`
}

func decodeResponses(w http.ResponseWriter, r *http.Request, v any) bool {
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || !strings.EqualFold(mt, "application/json") {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Content-Type must be application/json"})
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return false
	}
	return true
}

func responsesMessages(raw json.RawMessage) ([]schema.Message, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, errBadRequest("input is required")
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		if text == "" {
			return nil, errBadRequest("input must not be empty")
		}
		return []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}, nil
	}
	var items []struct {
		Type    string          `json:"type,omitempty"`
		Role    schema.Role     `json:"role,omitempty"`
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, errBadRequest("input must be a string or an array of message items")
	}
	if len(items) == 0 {
		return nil, errBadRequest("input must not be empty")
	}
	out := make([]schema.Message, 0, len(items))
	for _, item := range items {
		if item.Type != "" && item.Type != "message" {
			return nil, errBadRequest("only message input items are supported")
		}
		if item.Role != schema.RoleUser && item.Role != schema.RoleAssistant {
			return nil, errBadRequest("message roles must be user or assistant")
		}
		var text string
		if err := json.Unmarshal(item.Content, &text); err != nil {
			var parts []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if err := json.Unmarshal(item.Content, &parts); err != nil {
				return nil, errBadRequest("message content must be text")
			}
			for _, part := range parts {
				if part.Type != "input_text" && part.Type != "output_text" && part.Type != "text" {
					return nil, errBadRequest("only text content parts are supported")
				}
				text += part.Text
			}
		}
		out = append(out, schema.Message{Role: item.Role, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
	}
	return out, nil
}

func responseUsage(u *schema.Usage) map[string]int64 {
	if u == nil {
		return nil
	}
	input := u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
	return map[string]int64{"input_tokens": input, "output_tokens": u.OutputTokens, "total_tokens": input + u.OutputTokens}
}

func responseOutput(m *schema.Message) []map[string]any {
	if m == nil {
		return nil
	}
	var out []map[string]any
	textIndex := 0
	for _, b := range m.Content {
		switch b.Type {
		case schema.BlockText:
			out = append(out, map[string]any{
				"id": fmt.Sprintf("%s_text_%d", m.ID, textIndex), "type": "message", "status": "completed", "role": "assistant",
				"content": []map[string]any{{"type": "output_text", "text": b.Text, "annotations": []any{}}},
			})
			textIndex++
		case schema.BlockToolUse:
			out = append(out, map[string]any{
				"id": "fc_" + b.ToolCallID, "type": "function_call", "status": "completed", "call_id": b.ToolCallID,
				"name": b.ToolName, "arguments": string(b.Input),
			})
		}
	}
	return out
}

func responseOutputMessages(messages []*schema.Message) []map[string]any {
	var out []map[string]any
	for _, m := range messages {
		out = append(out, responseOutput(m)...)
	}
	return out
}

func threadLogLen(ctx context.Context, store log.Store, thread string) (int64, error) {
	h, err := store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return 0, err
	}
	n := h.Len()
	return n, h.Close()
}

func assistantMessagesAfter(ctx context.Context, store log.Store, thread string, from int64, skipInputs int) ([]*schema.Message, error) {
	h, err := store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	entries, err := h.Read(ctx, from, 0)
	if err != nil {
		return nil, err
	}
	var out []*schema.Message
	for _, e := range entries {
		if !log.Message.Is(e) {
			continue
		}
		m, err := log.Message.Decode(e)
		if err != nil {
			return nil, err
		}
		if skipInputs > 0 {
			skipInputs--
			continue
		}
		if m.Role == schema.RoleUser && schemaTranscriptText(m) != "" {
			out = nil
			continue
		}
		if m.Role == schema.RoleAssistant {
			cp := m
			out = append(out, &cp)
		}
	}
	return out, nil
}

func responseObject(id, model string, res *agent.Result, err error) map[string]any {
	return responseObjectAt(id, model, res, err, time.Now().Unix())
}

func responseObjectAt(id, model string, res *agent.Result, err error, created int64) map[string]any {
	status := "completed"
	var incomplete map[string]any
	if err != nil {
		status = "failed"
	} else if res == nil {
		status = "incomplete"
		incomplete = map[string]any{"reason": "no_result"}
	} else if res.Status == agent.StatusPaused || res.Status == agent.StatusOutcomeUnknown {
		status = "incomplete"
		incomplete = map[string]any{"reason": string(res.Status)}
	}
	var msg *schema.Message
	var usage *schema.Usage
	if res != nil {
		msg, usage = res.Message, res.Usage
	}
	obj := map[string]any{
		"id": id, "object": "response", "created_at": created, "status": status,
		"model": model, "output": responseOutput(msg), "usage": responseUsage(usage),
	}
	if incomplete != nil {
		obj["incomplete_details"] = incomplete
	}
	if err != nil {
		obj["error"] = map[string]string{"code": "server_error", "message": err.Error()}
	}
	return obj
}

func (s *Server) createProtocolThread(ctx context.Context, tenant, user, agentName string) (string, error) {
	thread := ""
	if s.cfg.Auth != nil {
		thread = tenant + "/" + user + "/" + id.New("thread")
	}
	h, err := s.createThread(ctx, agentName, thread, nil)
	if err != nil {
		return "", err
	}
	defer h.Close()
	return h.Header().ID, nil
}

func (s *Server) protocolPrincipal(r *http.Request) (string, string) {
	if s.cfg.Auth == nil {
		return "local", "local"
	}
	p, err := s.cfg.Auth.Authenticate(r.Context(), r)
	if err != nil {
		return "", ""
	}
	return p.Tenant, p.User
}

func (s *Server) handleResponses(w http.ResponseWriter, r *http.Request) {
	var req responsesCreateRequest
	if !decodeResponses(w, r, &req) {
		return
	}
	if req.Model == "" {
		writeErr(w, errBadRequest("model is required"))
		return
	}
	msgs, err := responsesMessages(req.Input)
	if err != nil {
		writeErr(w, err)
		return
	}
	tenant, user := s.protocolPrincipal(r)
	thread := ""
	if req.PreviousResponseID != "" {
		ref, err := decodeResponseID(req.PreviousResponseID)
		if err != nil {
			writeErr(w, err)
			return
		}
		thread = ref.Thread
		if !s.authorizeThreadID(w, r, thread) {
			return
		}
		if _, err := s.threadAgent(r.Context(), thread, req.Model); err != nil {
			writeErr(w, err)
			return
		}
	} else {
		registration, ok := s.cfg.Agents.registration(req.Model)
		if !ok {
			writeErr(w, errNotFound("agent"))
			return
		}
		if req.Stream && registration.info.Remote {
			// Streaming Responses execution is request-local rather than queue
			// admission. Reject before createProtocolThread so the unsupported
			// request cannot leave an empty remote thread behind.
			writeErr(w, errConflict("remote agents require queued non-streaming execution"))
			return
		}
		thread, err = s.createProtocolThread(r.Context(), tenant, user, req.Model)
		if err != nil {
			writeErr(w, err)
			return
		}
	}
	if req.Stream {
		if registration, ok := s.cfg.Agents.registration(req.Model); ok && registration.info.Remote {
			writeErr(w, errConflict("remote agents require queued non-streaming execution"))
			return
		}
	}
	if !req.Stream {
		startLen, err := threadLogLen(r.Context(), s.cfg.Store, thread)
		if err != nil {
			writeErr(w, err)
			return
		}
		runID, err := s.EnqueueRunFor(r.Context(), tenant, req.Model, thread, agent.Input{Messages: msgs})
		if err != nil {
			writeErr(w, err)
			return
		}
		run, err := s.WaitRun(r.Context(), runID)
		if err != nil {
			writeErr(w, err)
			return
		}
		var runErr error
		if run.Error != "" {
			runErr = fmt.Errorf("%s", run.Error)
		}
		obj := responseObject(encodeResponseID(thread, runID), req.Model, run.Result, runErr)
		messages, err := assistantMessagesAfter(r.Context(), s.cfg.Store, thread, startLen, len(msgs))
		if err != nil {
			writeErr(w, err)
			return
		}
		obj["output"] = responseOutputMessages(messages)
		writeJSON(w, http.StatusOK, obj)
		return
	}

	quota, err := s.admitQuota(r.Context(), tenant, req.Model, thread)
	if err != nil {
		writeErr(w, err)
		return
	}
	tokens := int64(0)
	defer func() { quota.Done(tokens) }()
	a, err := s.agent(r.Context(), req.Model)
	if err != nil {
		writeErr(w, err)
		return
	}
	responseID := encodeResponseID(thread, id.New("run"))
	seq := a.Stream(r.Context(), thread, agent.Input{Messages: msgs})
	result := writeResponsesSSE(w, seq, responseID, req.Model, thread)
	tokens = runTokens(&Run{Result: result})
}

type responsesStreamState struct {
	responseID, model, thread string
	seq                       int
	itemID                    string
	outputIndex               int
	contentIndex              int
	openText                  bool
	text                      strings.Builder
	result                    *agent.Result
	suppressText              bool
	items                     []map[string]any
}

func (st *responsesStreamState) event(w http.ResponseWriter, typ string, v map[string]any) {
	st.seq++
	v["type"] = typ
	v["sequence_number"] = st.seq
	writeRawSSE(w, typ, v)
}

func writeRawSSE(w http.ResponseWriter, event string, v any) {
	raw, _ := json.Marshal(v)
	if event != "" {
		fmt.Fprintf(w, "event: %s\n", event)
	}
	fmt.Fprintf(w, "data: %s\n\n", raw)
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
}

func writeResponsesSSE(w http.ResponseWriter, seq iter.Seq2[agent.Event, error], responseID, model, thread string) *agent.Result {
	fl, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, errors.New("serve: streaming unsupported"))
		return nil
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	st := &responsesStreamState{responseID: responseID, model: model, thread: thread}
	created := time.Now().Unix()
	base := responseObjectAt(responseID, model, nil, nil, created)
	base["status"] = "in_progress"
	delete(base, "incomplete_details")
	st.event(w, "response.created", map[string]any{"response": base})
	st.event(w, "response.in_progress", map[string]any{"response": base})
	closeText := func() {
		if !st.openText {
			return
		}
		text := st.text.String()
		part := map[string]any{"type": "output_text", "text": text, "annotations": []any{}}
		st.event(w, "response.output_text.done", map[string]any{"item_id": st.itemID, "output_index": st.outputIndex, "content_index": st.contentIndex, "text": text})
		st.event(w, "response.content_part.done", map[string]any{"item_id": st.itemID, "output_index": st.outputIndex, "content_index": st.contentIndex, "part": part})
		item := map[string]any{"id": st.itemID, "type": "message", "status": "completed", "role": "assistant", "content": []any{part}}
		st.event(w, "response.output_item.done", map[string]any{"output_index": st.outputIndex, "item": item})
		st.items = append(st.items, item)
		st.openText = false
		st.text.Reset()
		st.outputIndex++
	}
	for ev, err := range seq {
		if ev.Kind == agent.EventResult {
			st.result = ev.Result
		}
		if err != nil {
			closeText()
			st.event(w, "error", map[string]any{"code": "server_error", "message": err.Error()})
			failed := responseObjectAt(responseID, model, st.result, err, created)
			st.event(w, "response.failed", map[string]any{"response": failed})
			return st.result
		}
		if ev.Task != "" {
			continue
		}
		switch ev.Kind {
		case agent.EventTextDelta:
			if st.suppressText {
				continue
			}
			if !st.openText {
				st.itemID = id.New("msg")
				st.contentIndex = 0
				st.event(w, "response.output_item.added", map[string]any{"output_index": st.outputIndex, "item": map[string]any{"id": st.itemID, "type": "message", "status": "in_progress", "role": "assistant", "content": []any{}}})
				st.event(w, "response.content_part.added", map[string]any{"item_id": st.itemID, "output_index": st.outputIndex, "content_index": st.contentIndex, "part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}}})
				st.openText = true
			}
			st.text.WriteString(ev.Delta)
			st.event(w, "response.output_text.delta", map[string]any{"item_id": st.itemID, "output_index": st.outputIndex, "content_index": st.contentIndex, "delta": ev.Delta})
		case agent.EventToolStart:
			st.suppressText = false
		case agent.EventMessage:
			if ev.Message == nil || ev.Message.Role != schema.RoleAssistant {
				continue
			}
			wasOpen := st.openText
			closeText()
			if !wasOpen {
				if text := schemaTranscriptText(*ev.Message); text != "" {
					st.itemID = id.New("msg")
					part := map[string]any{"type": "output_text", "text": text, "annotations": []any{}}
					st.event(w, "response.output_item.added", map[string]any{"output_index": st.outputIndex, "item": map[string]any{"id": st.itemID, "type": "message", "status": "in_progress", "role": "assistant", "content": []any{}}})
					st.event(w, "response.content_part.added", map[string]any{"item_id": st.itemID, "output_index": st.outputIndex, "content_index": 0, "part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}}})
					st.event(w, "response.output_text.delta", map[string]any{"item_id": st.itemID, "output_index": st.outputIndex, "content_index": 0, "delta": text})
					st.event(w, "response.output_text.done", map[string]any{"item_id": st.itemID, "output_index": st.outputIndex, "content_index": 0, "text": text})
					st.event(w, "response.content_part.done", map[string]any{"item_id": st.itemID, "output_index": st.outputIndex, "content_index": 0, "part": part})
					item := map[string]any{"id": st.itemID, "type": "message", "status": "completed", "role": "assistant", "content": []any{part}}
					st.event(w, "response.output_item.done", map[string]any{"output_index": st.outputIndex, "item": item})
					st.items = append(st.items, item)
					st.outputIndex++
				}
			}
			st.suppressText = true
			for _, b := range ev.Message.Content {
				if b.Type != schema.BlockToolUse {
					continue
				}
				args := string(b.Input)
				item := map[string]any{"id": "fc_" + b.ToolCallID, "type": "function_call", "status": "in_progress", "call_id": b.ToolCallID, "name": b.ToolName, "arguments": ""}
				st.event(w, "response.output_item.added", map[string]any{"output_index": st.outputIndex, "item": item})
				st.event(w, "response.function_call_arguments.delta", map[string]any{"item_id": "fc_" + b.ToolCallID, "output_index": st.outputIndex, "delta": args})
				st.event(w, "response.function_call_arguments.done", map[string]any{"item_id": "fc_" + b.ToolCallID, "output_index": st.outputIndex, "arguments": args})
				item["status"] = "completed"
				item["arguments"] = args
				st.event(w, "response.output_item.done", map[string]any{"output_index": st.outputIndex, "item": item})
				st.items = append(st.items, item)
				st.outputIndex++
			}
		}
	}
	closeText()
	final := responseObjectAt(responseID, model, st.result, nil, created)
	final["output"] = st.items
	st.event(w, "response.completed", map[string]any{"response": final})
	fl.Flush()
	return st.result
}
