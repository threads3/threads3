package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// getAGUI streams a run as AG-UI events (design 21 T4; docs.ag-ui.com
// "Events"): RUN_STARTED, TEXT_MESSAGE_START/CONTENT/END (live deltas while
// the model streams; persisted messages — replay or non-streaming models —
// are sent whole), TOOL_CALL_START/ARGS/END from each assistant message's
// tool calls, TOOL_CALL_RESULT, STEP_STARTED/FINISHED for graph nodes,
// CUSTOM for approvals, RUN_FINISHED or RUN_ERROR. Server-sent events,
// `data: <event JSON>`; the stream closes after the run ends.
func (s *srv) getAGUI(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	ch, err := s.cfg.Engine.WatchTree(r.Context(), runID, 0) // sub-agents as CUSTOM subagent.* (design 22 F5)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	send := func(ev map[string]any) {
		ev["timestamp"] = time.Now().UnixMilli()
		b, _ := json.Marshal(ev)
		fmt.Fprintf(w, "data: %s\n\n", b)
		_ = rc.Flush()
	}
	m := &aguiMapper{s: s, r: r, runID: runID, send: send}
	ping := time.NewTicker(s.cfg.PingInterval)
	defer ping.Stop()
	var finished *schema.Event
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			_ = rc.Flush()
		case ev, ok := <-ch:
			if !ok {
				if finished != nil {
					m.event(*finished)
				}
				return
			}
			if ev.Type == schema.EventRunFinished && len(ev.Path) == 0 {
				// RUN_FINISHED comes last: sub-agent events still drain
				finished = &ev
				continue
			}
			if m.event(ev) {
				return
			}
		}
	}
}

type aguiMapper struct {
	s       *srv
	r       *http.Request
	runID   string
	send    func(map[string]any)
	started bool
	live    string // message id of the text being streamed ("" = none)
	n       int
}

// child maps a sub-agent's event to CUSTOM subagent.text / subagent.tool /
// subagent.finished {path, run_id, …}: AG-UI has no nested runs. A
// sub-agent's approvals use the same CUSTOM approval_requested /
// approval_resolved as the run's own (plus path and run_id): the client
// answers them like any other, or the sub-agent waits forever.
func (m *aguiMapper) child(ev schema.Event) {
	val := map[string]any{"path": ev.Path, "run_id": ev.RunID}
	name := ""
	switch ev.Type {
	case schema.EventApprovalRequested, schema.EventApprovalResolved:
		var d map[string]any
		if json.Unmarshal(ev.Data, &d) != nil {
			return
		}
		for k, v := range d {
			if _, taken := val[k]; !taken {
				val[k] = v
			}
		}
		name = strings.ReplaceAll(ev.Type, ".", "_")
	case schema.EventMessageDelta:
		var d struct{ Type, Delta string }
		if json.Unmarshal(ev.Data, &d) != nil || d.Type != "text_delta" || d.Delta == "" {
			return
		}
		name, val["delta"] = "subagent.text", d.Delta
	case schema.EventToolStarted:
		var d struct {
			CallID string `json:"call_id"`
			Name   string `json:"name"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		name, val["tool"], val["call_id"] = "subagent.tool", d.Name, d.CallID
	case schema.EventRunFinished:
		var d struct {
			Status string `json:"status"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		name, val["status"] = "subagent.finished", d.Status
	default:
		return
	}
	m.send(map[string]any{"type": "CUSTOM", "name": name, "value": val})
}

// event maps one engine event; true when the run ended.
func (m *aguiMapper) event(ev schema.Event) bool {
	if !m.started {
		m.started = true
		m.send(map[string]any{"type": "RUN_STARTED", "threadId": ev.TaskID, "runId": m.runID})
	}
	if len(ev.Path) > 0 {
		m.child(ev)
		return false
	}
	switch ev.Type {
	case schema.EventMessageDelta:
		var d struct{ Type, Delta string }
		if json.Unmarshal(ev.Data, &d) != nil || d.Type != "text_delta" || d.Delta == "" {
			return false
		}
		if m.live == "" {
			m.n++
			m.live = fmt.Sprintf("%s-live-%d", m.runID, m.n)
			m.send(map[string]any{"type": "TEXT_MESSAGE_START", "messageId": m.live, "role": "assistant"})
		}
		m.send(map[string]any{"type": "TEXT_MESSAGE_CONTENT", "messageId": m.live, "delta": d.Delta})
	case schema.EventMessageCompleted:
		var d struct {
			MessageID string `json:"message_id"`
			Seq       int64  `json:"seq"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		msg, ok := m.message(d.Seq)
		if m.live != "" {
			m.send(map[string]any{"type": "TEXT_MESSAGE_END", "messageId": m.live})
			m.live = ""
		} else if ok {
			if text := textOf(msg.Content); text != "" {
				m.send(map[string]any{"type": "TEXT_MESSAGE_START", "messageId": msg.ID, "role": "assistant"})
				m.send(map[string]any{"type": "TEXT_MESSAGE_CONTENT", "messageId": msg.ID, "delta": text})
				m.send(map[string]any{"type": "TEXT_MESSAGE_END", "messageId": msg.ID})
			}
		}
		if ok {
			for _, b := range msg.Content {
				if b.Type != schema.BlockToolUse {
					continue
				}
				m.send(map[string]any{"type": "TOOL_CALL_START", "toolCallId": b.ToolCallID, "toolCallName": b.ToolName, "parentMessageId": msg.ID})
				if len(b.Input) > 0 {
					m.send(map[string]any{"type": "TOOL_CALL_ARGS", "toolCallId": b.ToolCallID, "delta": string(b.Input)})
				}
				m.send(map[string]any{"type": "TOOL_CALL_END", "toolCallId": b.ToolCallID})
			}
		}
	case schema.EventToolCompleted:
		var d struct {
			CallID string `json:"call_id"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		m.send(map[string]any{"type": "TOOL_CALL_RESULT", "messageId": m.runID + "-result-" + d.CallID,
			"toolCallId": d.CallID, "content": m.result(d.CallID), "role": "tool"})
	case schema.EventGraphNodeStarted, schema.EventGraphNodeCompleted:
		var d struct {
			Node string `json:"node"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		t := "STEP_STARTED"
		if ev.Type == schema.EventGraphNodeCompleted {
			t = "STEP_FINISHED"
		}
		m.send(map[string]any{"type": t, "stepName": d.Node})
	case schema.EventCustom:
		var d struct {
			Name  string          `json:"name"`
			Value json.RawMessage `json:"value"`
		}
		if json.Unmarshal(ev.Data, &d) == nil {
			m.send(map[string]any{"type": "CUSTOM", "name": d.Name, "value": d.Value})
		}
	case schema.EventApprovalRequested, schema.EventApprovalResolved:
		m.send(map[string]any{"type": "CUSTOM", "name": strings.ReplaceAll(ev.Type, ".", "_"), "value": json.RawMessage(ev.Data)})
	case schema.EventRunFinished:
		var d struct {
			Status string           `json:"status"`
			Result string           `json:"result"`
			Output json.RawMessage  `json:"output"`
			Error  *store.ErrorInfo `json:"error"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		if d.Status == store.RunSucceeded {
			out := map[string]any{"type": "RUN_FINISHED", "threadId": ev.TaskID, "runId": m.runID, "outcome": map[string]any{"type": "success"}}
			if len(d.Output) > 0 {
				out["result"] = d.Output
			} else if d.Result != "" {
				out["result"] = d.Result
			}
			m.send(out)
		} else {
			msg, code := "run "+d.Status, d.Status
			if d.Error != nil {
				msg, code = d.Error.Message, string(d.Error.Code)
			}
			m.send(map[string]any{"type": "RUN_ERROR", "message": msg, "code": code})
		}
		return true
	}
	return false
}

func (m *aguiMapper) view() (runtime.RunView, bool) {
	v, err := m.s.cfg.Engine.Get(m.r.Context(), m.runID)
	return v, err == nil
}

func (m *aguiMapper) message(seq int64) (schema.Message, bool) {
	v, ok := m.view()
	if !ok {
		return schema.Message{}, false
	}
	for _, mr := range v.Messages {
		if mr.Seq == seq {
			return mr.Message, true
		}
	}
	return schema.Message{}, false
}

func (m *aguiMapper) result(callID string) string {
	v, ok := m.view()
	if !ok {
		return ""
	}
	for _, c := range v.Calls {
		if c.CallID == callID && c.Result != nil {
			return textOf(c.Result.Content)
		}
	}
	return ""
}

func textOf(bs []schema.Block) string {
	var b strings.Builder
	for _, x := range bs {
		if x.Type == schema.BlockText {
			b.WriteString(x.Text)
		}
	}
	return b.String()
}

// postAGUI is the AG-UI input side: a RunAgentInput (threadId, messages,
// …) starts a run of the named agent — the last user message is the input,
// threadId continues that task (a new thread when it names no task yet) —
// and the run streams back as AG-UI events in the same response.
func (s *srv) postAGUI(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ThreadID string `json:"threadId"`
		RunID    string `json:"runId"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		State          json.RawMessage `json:"state"`
		Tools          json.RawMessage `json:"tools"`
		Context        json.RawMessage `json:"context"`
		ForwardedProps json.RawMessage `json:"forwardedProps"`
		ParentRunID    string          `json:"parentRunId"`
		Resume         json.RawMessage `json:"resume"`
	}
	// AG-UI clients send open-ended messages (ids, tool calls, names…):
	// decode permissively, bounded like other bodies
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20+1))
	if err != nil || len(body) > 1<<20 {
		s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput, "agui: body too large or unreadable"))
		return
	}
	if err := json.Unmarshal(body, &in); err != nil {
		s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput, "agui: invalid RunAgentInput: %v", err))
		return
	}
	scope, _ := r.Context().Value(scopeKey).(string)
	def, ok := s.agent(scope, r.PathValue("agent"))
	if !ok {
		s.writeErr(w, r, schema.Errorf(schema.CodeNotFound, "unknown agent %q", r.PathValue("agent")))
		return
	}
	var text string
	for i := len(in.Messages) - 1; i >= 0 && text == ""; i-- {
		if in.Messages[i].Role != "user" {
			continue
		}
		var str string
		if json.Unmarshal(in.Messages[i].Content, &str) == nil {
			text = str
			continue
		}
		var parts []struct{ Type, Text string }
		if json.Unmarshal(in.Messages[i].Content, &parts) == nil {
			for _, p := range parts {
				if p.Type == "text" {
					text += p.Text
				}
			}
		}
	}
	if strings.TrimSpace(text) == "" {
		s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput, "agui: no user message"))
		return
	}
	req := runtime.SubmitRequest{RequestID: r.Header.Get("Idempotency-Key"), Definition: def, Input: runtime.TextInput(text)}
	if in.ThreadID != "" {
		if _, ok, err := s.cfg.Engine.LatestRunOfTask(r.Context(), in.ThreadID); err == nil && ok {
			req.TaskID = in.ThreadID
		}
	}
	ref, err := s.cfg.Engine.Submit(r.Context(), req)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	r.SetPathValue("id", ref.RunID)
	s.getAGUI(w, r)
}
