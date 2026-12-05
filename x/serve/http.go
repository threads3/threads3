package serve

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// Handler returns the REST/SSE adapter.
func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /v1/agents", s.handleAgents)
	m.HandleFunc("POST /v1/threads", s.handleCreateThread)
	m.HandleFunc("GET /v1/threads/{id}", s.handleThread)
	m.HandleFunc("POST /v1/threads/{id}/runs", s.handleRun)
	m.HandleFunc("GET /v1/threads/{id}/runs/{run}", s.handleRunState)
	m.HandleFunc("DELETE /v1/threads/{id}/runs/{run}", s.handleCancel)
	m.HandleFunc("POST /v1/threads/{id}/resume", s.handleResume)
	m.HandleFunc("POST /v1/threads/{id}/reconcile", s.handleReconcile)
	m.HandleFunc("POST /v1/threads/{id}/steer", s.handleSteer)
	m.HandleFunc("POST /v1/threads/{id}/fork", s.handleFork)
	m.HandleFunc("GET /v1/threads/{id}/entries", s.handleEntries)
	return m
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	var nf errNotFound
	if errors.As(err, &nf) || errors.Is(err, log.ErrNotFound) {
		status = http.StatusNotFound
	} else if errors.Is(err, log.ErrInvalid) || strings.Contains(err.Error(), "invalid") {
		status = http.StatusBadRequest
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return false
	}
	return true
}

func (s *Server) handleAgents(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"agents": s.cfg.Agents.Agents()})
}

type createThreadRequest struct {
	Agent string `json:"agent"`
	ID    string `json:"id,omitempty"`
}

func (s *Server) handleCreateThread(w http.ResponseWriter, r *http.Request) {
	var req createThreadRequest
	if !decode(w, r, &req) {
		return
	}
	if _, err := s.agent(r.Context(), req.Agent); err != nil {
		writeErr(w, err)
		return
	}
	h, err := s.cfg.Store.Create(r.Context(), log.Header{ID: req.ID, Meta: map[string]string{"agent": req.Agent}})
	if err != nil {
		writeErr(w, err)
		return
	}
	id := h.Header().ID
	_ = h.Close()
	writeJSON(w, 201, map[string]any{"id": id, "agent": req.Agent})
}

func (s *Server) handleThread(w http.ResponseWriter, r *http.Request) {
	info, err := s.cfg.Store.Stat(r.Context(), r.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"id": info.Header.ID, "agent": info.Header.Meta["agent"], "entries": info.Entries, "updated": info.Updated, "parent": info.Header.Parent, "forked_at": info.Header.ForkedAt})
}

type runRequest struct {
	Agent      string           `json:"agent"`
	Prompt     string           `json:"prompt,omitempty"`
	Messages   []schema.Message `json:"messages,omitempty"`
	Background bool             `json:"background,omitempty"`
}

func (s *Server) handleRun(w http.ResponseWriter, r *http.Request) {
	var req runRequest
	if !decode(w, r, &req) {
		return
	}
	thread := r.PathValue("id")
	in := agent.Input{Messages: req.Messages}
	if req.Prompt != "" {
		in = agent.Prompt(req.Prompt)
	}
	if r.URL.Query().Get("stream") == "true" {
		a, err := s.agent(r.Context(), req.Agent)
		if err != nil {
			writeErr(w, err)
			return
		}
		s.writeSSE(w, r, thread, a.Stream(r.Context(), thread, in))
		return
	}
	runID, err := s.EnqueueRun(r.Context(), req.Agent, thread, in)
	if err != nil {
		writeErr(w, err)
		return
	}
	if req.Background || r.URL.Query().Get("background") == "true" {
		writeJSON(w, 202, map[string]any{"run": runID})
		return
	}
	run, err := s.WaitRun(r.Context(), runID)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, run)
}

func (s *Server) writeSSE(w http.ResponseWriter, r *http.Request, thread string, seq func(func(agent.Event, error) bool)) {
	fl, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, errors.New("serve: streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	write := func(id int64, event string, data any) {
		b, _ := json.Marshal(data)
		if id >= 0 {
			fmt.Fprintf(w, "id: %d\n", id)
		}
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		fl.Flush()
	}
	if last := r.Header.Get("Last-Event-ID"); last != "" {
		var from int64
		if _, err := fmt.Sscan(last, &from); err == nil {
			if h, err := s.cfg.Store.Open(r.Context(), thread, log.ReadOnly); err == nil {
				es, _ := h.Read(r.Context(), from+1, 0)
				for _, e := range es {
					if e.Type != log.Message.Name() {
						continue
					}
					m, err := log.Message.Decode(e)
					if err == nil {
						write(e.Seq, string(agent.EventMessage), agent.Event{Kind: agent.EventMessage, Seq: e.Seq, Message: &m})
					}
				}
				h.Close()
			}
		}
	}
	for ev, err := range seq {
		if err != nil {
			write(-1, "error", map[string]string{"error": err.Error()})
			return
		}
		id := ev.Seq
		if ev.Kind != agent.EventMessage {
			id = -1
		}
		write(id, string(ev.Kind), ev)
	}
}

func (s *Server) handleRunState(w http.ResponseWriter, r *http.Request) {
	run, err := s.Run(r.PathValue("id"), r.PathValue("run"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, run)
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	if err := s.CancelRun(r.PathValue("id"), r.PathValue("run")); err != nil {
		writeErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleResume(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Agent   string         `json:"agent"`
		Answers map[string]any `json:"answers"`
	}
	if !decode(w, r, &req) {
		return
	}
	a, err := s.agent(r.Context(), req.Agent)
	if err != nil {
		writeErr(w, err)
		return
	}
	if r.URL.Query().Get("stream") == "true" {
		s.writeSSE(w, r, r.PathValue("id"), a.ResumeStream(r.Context(), r.PathValue("id"), req.Answers))
		return
	}
	res, err := a.Resume(r.Context(), r.PathValue("id"), req.Answers)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, res)
}

func (s *Server) handleReconcile(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Agent   string          `json:"agent"`
		Key     string          `json:"key"`
		Verdict durable.Verdict `json:"verdict"`
	}
	if !decode(w, r, &req) {
		return
	}
	a, err := s.agent(r.Context(), req.Agent)
	if err != nil {
		writeErr(w, err)
		return
	}
	res, err := a.Reconcile(r.Context(), r.PathValue("id"), req.Key, req.Verdict)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, res)
}

func (s *Server) handleSteer(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Agent    string           `json:"agent"`
		Messages []schema.Message `json:"messages"`
	}
	if !decode(w, r, &req) {
		return
	}
	a, err := s.agent(r.Context(), req.Agent)
	if err != nil {
		writeErr(w, err)
		return
	}
	if err := a.Steer(r.Context(), r.PathValue("id"), req.Messages...); err != nil {
		writeErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleFork(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID string `json:"id,omitempty"`
		At string `json:"at,omitempty"`
	}
	if !decode(w, r, &req) {
		return
	}
	src, err := s.cfg.Store.Open(r.Context(), r.PathValue("id"), log.ReadOnly)
	if err != nil {
		writeErr(w, err)
		return
	}
	defer src.Close()
	meta := map[string]string{}
	for k, v := range src.Header().Meta {
		meta[k] = v
	}
	h, err := log.Fork(r.Context(), s.cfg.Store, src, req.At, log.Header{ID: req.ID, Meta: meta})
	if err != nil {
		writeErr(w, err)
		return
	}
	id := h.Header().ID
	_ = h.Close()
	writeJSON(w, 201, map[string]string{"id": id})
}

func (s *Server) handleEntries(w http.ResponseWriter, r *http.Request) {
	h, err := s.cfg.Store.Open(r.Context(), r.PathValue("id"), log.ReadOnly)
	if err != nil {
		writeErr(w, err)
		return
	}
	defer h.Close()
	from := int64(0)
	limit := 0
	if v := r.URL.Query().Get("from"); v != "" {
		from, err = strconv.ParseInt(v, 10, 64)
		if err != nil || from < 0 {
			writeJSON(w, 400, map[string]string{"error": "invalid from"})
			return
		}
	}
	if v := r.URL.Query().Get("limit"); v != "" {
		limit, err = strconv.Atoi(v)
		if err != nil || limit < 0 {
			writeJSON(w, 400, map[string]string{"error": "invalid limit"})
			return
		}
	}
	es, err := h.Read(r.Context(), from, limit)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"entries": es})
}
