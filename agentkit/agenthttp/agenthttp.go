// Package agenthttp exposes any agentkit.Agent or deep.Agent over HTTP
// and Server-Sent Events without requiring the full multi-tenant engine
// (engine/local/server). It is intended for Go services embedding a
// library-mode agent directly behind net/http:
//
//	mux.Handle("/agent/", http.StripPrefix("/agent", agenthttp.New(a)))
//
// Endpoints:
//
//	GET  /healthz          {"status":"ok"} liveness / readiness probe
//	POST /chat             {"thread_id":"...", "prompt":"...", "parts":[...]} (add ?stream=1 or Accept: text/event-stream for SSE)
//	POST /approve          {"thread_id":"...", "approve_all":true | "decisions":{...}} (also supports SSE)
//	POST /continue         {"thread_id":"..."} resume an interrupted/incomplete checkpoint without new input (also supports SSE)
//	GET  /threads/{id}     latest thread messages and pending approvals
//	/inspect/              optional kernel/inspect debugger UI when Options.Inspect is true
package agenthttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"strings"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/inspect"
	"github.com/threads3/threads3/schema"
)

// Runner is satisfied by both *agentkit.Agent and *deep.Agent.
type Runner interface {
	Invoke(ctx context.Context, thread string, in agentkit.Input, opts ...agentkit.InvokeOption) (*agentkit.Result, error)
	Stream(ctx context.Context, thread string, in agentkit.Input, opts ...agentkit.InvokeOption) iter.Seq2[agentkit.Event, error]
	State(ctx context.Context, thread string) (*kernel.Snapshot, error)
	InspectHandler(opts ...inspect.Options) http.Handler
}

// Options configures New.
type Options struct {
	// MaxBodyBytes bounds JSON request bodies (default 1 MiB).
	MaxBodyBytes int64
	// Context extracts per-request runtime context passed via
	// agentkit.WithContext (e.g. authenticated user/tenant).
	Context func(r *http.Request) any
	// Inspect mounts the kernel/inspect debugger UI at /inspect/ (off by
	// default; enable only on local or authenticated addresses).
	Inspect        bool
	InspectOptions inspect.Options
}

// Part is one optional multimodal attachment in ChatRequest.
// Supported Type values: "text", "image" (URL or base64 Data), and "pdf" / "document" (base64 Data).
type Part struct {
	Type      string `json:"type"`
	Text      string `json:"text,omitempty"`
	URL       string `json:"url,omitempty"`
	MediaType string `json:"media_type,omitempty"`
	Data      []byte `json:"data,omitempty"`
	Name      string `json:"name,omitempty"`
}

// ChatRequest is the JSON body of POST /chat.
type ChatRequest struct {
	ThreadID string `json:"thread_id,omitempty"`
	Prompt   string `json:"prompt"`
	Parts    []Part `json:"parts,omitempty"`
}

// ContinueRequest is the JSON body of POST /continue.
type ContinueRequest struct {
	ThreadID string `json:"thread_id"`
}

// ApproveRequest is the JSON body of POST /approve.
type ApproveRequest struct {
	ThreadID   string                       `json:"thread_id"`
	ApproveAll bool                         `json:"approve_all,omitempty"`
	Decisions  map[string]agentkit.Decision `json:"decisions,omitempty"`
}

// ChatResponse is the JSON response of POST /chat and POST /approve when
// not streaming.
type ChatResponse struct {
	ThreadID    string                              `json:"thread_id"`
	Text        string                              `json:"text"`
	Interrupted bool                                `json:"interrupted,omitempty"`
	Approvals   map[string]agentkit.ApprovalRequest `json:"approvals,omitempty"`
	Usage       schema.Usage                        `json:"usage"`
}

// ThreadResponse is the JSON response of GET /threads/{id}.
type ThreadResponse struct {
	ThreadID   string                              `json:"thread_id"`
	Step       int                                 `json:"step"`
	Messages   []schema.Message                    `json:"messages"`
	Interrupts []kernel.PendingInterrupt           `json:"interrupts,omitempty"`
	Approvals  map[string]agentkit.ApprovalRequest `json:"approvals,omitempty"`
}

// New returns an http.Handler serving a over HTTP+SSE.
func New(a Runner, opts ...Options) http.Handler {
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.MaxBodyBytes <= 0 {
		o.MaxBodyBytes = 1 << 20
	}
	h := &handler{a: a, o: o}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /chat", h.postChat)
	mux.HandleFunc("POST /approve", h.postApprove)
	mux.HandleFunc("POST /continue", h.postContinue)
	mux.HandleFunc("GET /threads/{id}", h.getThread)
	if o.Inspect {
		mux.Handle("/inspect/", http.StripPrefix("/inspect", a.InspectHandler(o.InspectOptions)))
	}
	return mux
}

type handler struct {
	a Runner
	o Options
}

func (h *handler) invokeOpts(r *http.Request) []agentkit.InvokeOption {
	if h.o.Context == nil {
		return nil
	}
	if v := h.o.Context(r); v != nil {
		return []agentkit.InvokeOption{agentkit.WithContext(v)}
	}
	return nil
}

func (h *handler) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	body := http.MaxBytesReader(w, r.Body, h.o.MaxBodyBytes)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeErr(w, http.StatusBadRequest, "unexpected trailing JSON data")
		return false
	}
	return true
}

func wantsStream(r *http.Request) bool {
	if r.URL.Query().Get("stream") == "1" || r.URL.Query().Get("stream") == "true" {
		return true
	}
	return strings.Contains(r.Header.Get("Accept"), "text/event-stream")
}

func (h *handler) postChat(w http.ResponseWriter, r *http.Request) {
	var req ChatRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.Prompt) == "" && len(req.Parts) == 0 {
		writeErr(w, http.StatusBadRequest, "prompt or parts is required")
		return
	}
	var (
		in  agentkit.Input
		err error
	)
	if len(req.Parts) == 0 {
		in = agentkit.Prompt(req.Prompt)
	} else {
		parts := make([]agentkit.Part, 0, len(req.Parts))
		for i, p := range req.Parts {
			ap, perr := toAgentPart(p)
			if perr != nil {
				writeErr(w, http.StatusBadRequest, fmt.Sprintf("parts[%d]: %s", i, perr))
				return
			}
			parts = append(parts, ap)
		}
		in, err = agentkit.PromptWith(req.Prompt, parts...)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	thread := req.ThreadID
	if thread == "" {
		thread = id.New("thread")
	}
	h.run(w, r, thread, in)
}

func toAgentPart(p Part) (agentkit.Part, error) {
	switch strings.ToLower(strings.TrimSpace(p.Type)) {
	case "text":
		if p.Text == "" {
			return agentkit.Part{}, errors.New("text part requires text")
		}
		return agentkit.TextPart(p.Text), nil
	case "image":
		if p.URL != "" && len(p.Data) > 0 {
			return agentkit.Part{}, errors.New("image part must set url or data, not both")
		}
		if p.URL != "" {
			return agentkit.ImageURL(p.URL), nil
		}
		return agentkit.ImageBytes(p.MediaType, p.Data), nil
	case "pdf", "document":
		return agentkit.PDFBytes(p.Name, p.Data), nil
	default:
		return agentkit.Part{}, fmt.Errorf("unsupported part type %q (want text, image, or pdf)", p.Type)
	}
}

func (h *handler) postContinue(w http.ResponseWriter, r *http.Request) {
	var req ContinueRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.ThreadID) == "" {
		writeErr(w, http.StatusBadRequest, "thread_id is required")
		return
	}
	if _, err := h.a.State(r.Context(), req.ThreadID); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	h.run(w, r, req.ThreadID, agentkit.Continue())
}

func (h *handler) postApprove(w http.ResponseWriter, r *http.Request) {
	var req ApproveRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.ThreadID) == "" {
		writeErr(w, http.StatusBadRequest, "thread_id is required")
		return
	}
	var in agentkit.Input
	switch {
	case req.ApproveAll:
		snap, err := h.a.State(r.Context(), req.ThreadID)
		if err != nil {
			writeErr(w, http.StatusNotFound, err.Error())
			return
		}
		if len(snap.Interrupts) == 0 {
			writeErr(w, http.StatusConflict, "thread has no pending approvals")
			return
		}
		in = agentkit.ApproveAll(&agentkit.Result{Thread: req.ThreadID, Interrupts: snap.Interrupts, State: snap.State})
	case len(req.Decisions) > 0:
		vs := make(map[string]any, len(req.Decisions))
		for k, d := range req.Decisions {
			vs[k] = d
		}
		in = agentkit.ResumeEach(vs)
	default:
		writeErr(w, http.StatusBadRequest, "set approve_all or decisions")
		return
	}
	h.run(w, r, req.ThreadID, in)
}

func (h *handler) run(w http.ResponseWriter, r *http.Request, thread string, in agentkit.Input) {
	opts := h.invokeOpts(r)
	if !wantsStream(r) {
		res, err := h.a.Invoke(r.Context(), thread, in, opts...)
		if err != nil {
			writeErr(w, statusOf(err), err.Error())
			return
		}
		resp := ChatResponse{
			ThreadID:    res.Thread,
			Text:        res.Text(),
			Interrupted: res.Interrupted(),
			Usage:       res.Usage(),
		}
		if res.Interrupted() {
			resp.Approvals = agentkit.Requests(res)
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}

	fl, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	writeSSE(w, fl, "started", map[string]string{"thread_id": thread})

	var lastInterrupts []kernel.PendingInterrupt
	for ev, err := range h.a.Stream(r.Context(), thread, in, opts...) {
		if err != nil {
			writeSSE(w, fl, "error", map[string]string{"error": err.Error()})
			return
		}
		switch ev.Kind {
		case agentkit.EventText:
			writeSSE(w, fl, "text", map[string]any{"agent": ev.Agent, "path": ev.Path, "text": ev.Text})
		case agentkit.EventThinking:
			writeSSE(w, fl, "thinking", map[string]any{"agent": ev.Agent, "path": ev.Path, "text": ev.Text})
		case agentkit.EventToolStart:
			writeSSE(w, fl, "tool_start", map[string]any{"agent": ev.Agent, "path": ev.Path, "tool": ev.Tool})
		case agentkit.EventToolResult:
			writeSSE(w, fl, "tool_result", map[string]any{"agent": ev.Agent, "path": ev.Path, "tool": ev.Tool})
		case agentkit.EventInterrupt:
			lastInterrupts = ev.Interrupts
			approvals := agentkit.Requests(&agentkit.Result{Thread: thread, Interrupts: ev.Interrupts})
			writeSSE(w, fl, "interrupt", map[string]any{"thread_id": thread, "interrupts": ev.Interrupts, "approvals": approvals})
		}
	}
	writeSSE(w, fl, "done", map[string]any{"thread_id": thread, "interrupted": len(lastInterrupts) > 0})
}

func (h *handler) getThread(w http.ResponseWriter, r *http.Request) {
	tid := r.PathValue("id")
	snap, err := h.a.State(r.Context(), tid)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	resp := ThreadResponse{
		ThreadID:   snap.ThreadID,
		Step:       snap.Step,
		Messages:   agentkit.Messages.Get(snap.State),
		Interrupts: snap.Interrupts,
	}
	if len(snap.Interrupts) > 0 {
		resp.Approvals = agentkit.Requests(&agentkit.Result{Thread: tid, Interrupts: snap.Interrupts, State: snap.State})
	}
	writeJSON(w, http.StatusOK, resp)
}

func writeSSE(w http.ResponseWriter, fl http.Flusher, event string, payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
	fl.Flush()
}

func statusOf(err error) int {
	if errors.Is(err, kernel.ErrThreadBusy) || errors.Is(err, kernel.ErrLeaseLost) {
		return http.StatusConflict
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout
	}
	switch schema.CodeOf(err) {
	case schema.CodeInvalidInput:
		return http.StatusBadRequest
	case schema.CodeUnauthorized:
		return http.StatusUnauthorized
	case schema.CodePolicyDenied:
		return http.StatusForbidden
	case schema.CodeNotFound:
		return http.StatusNotFound
	case schema.CodeStateConflict, schema.CodeTaskBusy, schema.CodeTransactionConflict:
		return http.StatusConflict
	case schema.CodeRateLimited:
		return http.StatusTooManyRequests
	case schema.CodeCapabilityMissing:
		return http.StatusNotImplemented
	case schema.CodeProviderUnavailable:
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
