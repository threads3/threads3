// Package inspect serves a kernel Runnable's threads over HTTP for
// debugging (a small LangGraph Studio): the graph as Mermaid, the stored
// threads, a thread's state at any checkpoint, its history, forks
// (update_state on a past checkpoint) and replays / resumes from a
// checkpoint. Mount it on a local, authenticated address only: it reads
// every thread and, unless ReadOnly, runs the graph.
package inspect

import (
	"context"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
)

// Options configure the handler.
type Options struct {
	// ReadOnly refuses forks, replays and resumes.
	ReadOnly bool
	// Saver lists the threads when it implements checkpoint.ThreadLister
	// (nil: the Runnable's own saver; one that cannot list → GET /threads
	// answers 501 and the UI asks for a thread id).
	Saver checkpoint.Saver
	// Context returns the run-time context of a replay (kernel.Config.Context);
	// nil runs without one.
	Context func(r *http.Request) any
	// ModelLog serves the Model I/O tab: the model calls of a thread as
	// they were sent and answered (agentkit.NewModelLog with
	// agentkit/deep WithModelLog); nil hides it.
	ModelLog ModelLog
	// Chain serves the Middleware tab (GET /chain): any JSON-encodable
	// description of the active middleware chain (agentkit.ChainInfo,
	// populated automatically by agentkit.Agent.InspectHandler); nil hides it.
	Chain any
}

// ModelLog lists a thread's recorded model calls (any JSON-encodable list).
type ModelLog interface {
	ModelCalls(thread string) any
}

// Snapshot is a checkpoint as the API returns it.
type Snapshot struct {
	ThreadID     string                     `json:"thread_id"`
	CheckpointID string                     `json:"checkpoint_id"`
	ParentID     string                     `json:"parent_id,omitempty"`
	Step         int                        `json:"step"`
	Source       string                     `json:"source,omitempty"`
	Values       map[string]json.RawMessage `json:"values,omitempty"`
	Next         []string                   `json:"next"`
	Interrupts   []kernel.PendingInterrupt  `json:"interrupts,omitempty"`
	CreatedAt    time.Time                  `json:"created_at"`
}

func snapshotOf(s kernel.Snapshot) Snapshot {
	next := s.Next
	if next == nil {
		next = []string{}
	}
	return Snapshot{ThreadID: s.ThreadID, CheckpointID: s.CheckpointID, ParentID: s.ParentID, Step: s.Step, Source: s.Source,
		Values: s.State.Values(), Next: next, Interrupts: s.Interrupts, CreatedAt: s.CreatedAt}
}

// Handler serves:
//
//	GET  /                                         the debugger UI (ui/)
//	GET  /info                                     {"read_only", "threads", "model_io", "chain"}
//	GET  /graph                                    {"mermaid": "...", "topology": {nodes, edges}}
//	GET  /chain                                    active middleware chain (with Options.Chain)
//	GET  /threads?limit=n                          {"threads": [...]}
//	GET  /threads/{id}/state?checkpoint=c          Snapshot
//	GET  /threads/{id}/model-io                    {"calls": [...]} with Options.ModelLog
//	GET  /threads/{id}/history?limit=n&values=0    {"history": [Snapshot...]} newest first (values=0: without state values)
//	POST /threads/{id}/state  {checkpoint, as_node, values}   fork: {"checkpoint_id": ...}
//	POST /threads/{id}/run    {checkpoint, resume? | input?}  replay / resume / new input (channel writes
//	     through the reducers from START, e.g. a user message): Snapshot of the result
//	     ?stream=1: Server-Sent Events while it runs (task, updates,
//	     custom, interrupt, values — without the full state), then
//	     "done" {checkpoint_id} or "error" {error}
func Handler(r *kernel.Runnable, o Options) http.Handler {
	if o.Saver == nil {
		o.Saver = r.Saver()
	}
	h := &handler{r: r, o: o}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /info", func(w http.ResponseWriter, _ *http.Request) {
		_, listable := o.Saver.(checkpoint.ThreadLister)
		writeJSON(w, http.StatusOK, map[string]bool{"read_only": o.ReadOnly, "threads": listable, "model_io": o.ModelLog != nil, "chain": o.Chain != nil})
	})
	mux.HandleFunc("GET /graph", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"mermaid": r.Mermaid(), "topology": r.Topology()})
	})
	mux.HandleFunc("GET /chain", func(w http.ResponseWriter, _ *http.Request) {
		if o.Chain == nil {
			writeErr(w, http.StatusNotFound, errors.New("no middleware chain configured"))
			return
		}
		writeJSON(w, http.StatusOK, o.Chain)
	})
	mux.HandleFunc("GET /threads", h.threads)
	mux.HandleFunc("GET /threads/{id}/state", h.state)
	mux.HandleFunc("GET /threads/{id}/history", h.history)
	mux.HandleFunc("GET /threads/{id}/model-io", func(w http.ResponseWriter, req *http.Request) {
		if o.ModelLog == nil {
			writeErr(w, http.StatusNotFound, errors.New("no model log configured (agentkit.WithModelLog)"))
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"calls": o.ModelLog.ModelCalls(req.PathValue("id"))})
	})
	mux.HandleFunc("POST /threads/{id}/state", h.fork)
	mux.HandleFunc("POST /threads/{id}/run", h.run)
	mux.Handle("GET /", uiHandler())
	return mux
}

type handler struct {
	r *kernel.Runnable
	o Options
}

func (h *handler) threads(w http.ResponseWriter, req *http.Request) {
	tl, ok := h.o.Saver.(checkpoint.ThreadLister)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("the saver cannot list threads"))
		return
	}
	ids, err := tl.Threads(req.Context(), limitOf(req, 100))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if ids == nil {
		ids = []string{}
	}
	writeJSON(w, http.StatusOK, map[string][]string{"threads": ids})
}

func (h *handler) state(w http.ResponseWriter, req *http.Request) {
	cfg := kernel.Thread(req.PathValue("id")).At(req.URL.Query().Get("checkpoint"))
	s, err := h.r.GetState(req.Context(), cfg)
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	writeJSON(w, http.StatusOK, snapshotOf(*s))
}

func (h *handler) history(w http.ResponseWriter, req *http.Request) {
	snaps, err := h.r.History(req.Context(), req.PathValue("id"), limitOf(req, 50))
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	light := req.URL.Query().Get("values") == "0"
	out := make([]Snapshot, 0, len(snaps))
	for _, s := range snaps {
		sn := snapshotOf(s)
		if light {
			sn.Values = nil // the timeline; GET /state fetches one checkpoint's values
		}
		out = append(out, sn)
	}
	writeJSON(w, http.StatusOK, map[string][]Snapshot{"history": out})
}

// rejectCrossSite guards state-mutating POST endpoints against cross-site
// browser requests (CSRF / no-cors form POSTs against a local debugger).
func rejectCrossSite(w http.ResponseWriter, req *http.Request) bool {
	if sfs := strings.TrimSpace(req.Header.Get("Sec-Fetch-Site")); sfs == "cross-site" {
		writeErr(w, http.StatusForbidden, errors.New("cross-site request refused"))
		return true
	}
	if origin := strings.TrimSpace(req.Header.Get("Origin")); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || !strings.EqualFold(u.Host, req.Host) {
			writeErr(w, http.StatusForbidden, errors.New("cross-origin request refused"))
			return true
		}
	}
	if ct := strings.TrimSpace(req.Header.Get("Content-Type")); ct != "" {
		mt, _, err := mime.ParseMediaType(ct)
		if err != nil || mt != "application/json" {
			writeErr(w, http.StatusUnsupportedMediaType, errors.New("Content-Type must be application/json"))
			return true
		}
	}
	return false
}

func (h *handler) fork(w http.ResponseWriter, req *http.Request) {
	if h.o.ReadOnly {
		writeErr(w, http.StatusForbidden, errors.New("read-only"))
		return
	}
	if rejectCrossSite(w, req) {
		return
	}
	var body struct {
		Checkpoint string                     `json:"checkpoint"`
		AsNode     string                     `json:"as_node"`
		Values     map[string]json.RawMessage `json:"values"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 4<<20)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var ws []kernel.Write
	for name, v := range body.Values {
		ws = append(ws, kernel.Write{Channel: name, Value: v})
	}
	cfg, err := h.r.UpdateState(req.Context(), kernel.Thread(req.PathValue("id")).At(body.Checkpoint), body.AsNode, ws...)
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"thread_id": cfg.ThreadID, "checkpoint_id": cfg.CheckpointID})
}

func (h *handler) run(w http.ResponseWriter, req *http.Request) {
	if h.o.ReadOnly {
		writeErr(w, http.StatusForbidden, errors.New("read-only"))
		return
	}
	if rejectCrossSite(w, req) {
		return
	}
	var body struct {
		Checkpoint string                     `json:"checkpoint"`
		Resume     json.RawMessage            `json:"resume"`
		Input      map[string]json.RawMessage `json:"input"` // new input: channel writes from START
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 4<<20)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	cfg := kernel.Thread(req.PathValue("id")).At(body.Checkpoint)
	if h.o.Context != nil {
		cfg.Context = h.o.Context(req)
	}
	var in *kernel.Input
	switch {
	case len(body.Resume) > 0 && body.Input != nil:
		writeErr(w, http.StatusBadRequest, errors.New("give resume or input, not both"))
		return
	case len(body.Resume) > 0:
		in = kernel.Resume(body.Resume)
	case body.Input != nil:
		var ws []kernel.Write
		for name, v := range body.Input {
			ws = append(ws, kernel.Write{Channel: name, Value: v})
		}
		in = kernel.Values(ws...)
	}
	if req.URL.Query().Get("stream") == "1" {
		h.stream(w, req, cfg, in)
		return
	}
	res, err := h.r.Invoke(context.WithoutCancel(req.Context()), cfg, in)
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	s, err := h.r.GetState(req.Context(), kernel.Thread(cfg.ThreadID).At(res.CheckpointID))
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	writeJSON(w, http.StatusOK, snapshotOf(*s))
}

// streamEvent is a kernel event on the wire (the full state is left out:
// the UI reloads the checkpoint when the run ends).
type streamEvent struct {
	Kind       kernel.EventKind           `json:"kind"`
	Step       int                        `json:"step"`
	Node       string                     `json:"node,omitempty"`
	TaskID     string                     `json:"task_id,omitempty"`
	Writes     map[string]json.RawMessage `json:"writes,omitempty"` // channel → written value
	Value      json.RawMessage            `json:"value,omitempty"`
	Interrupts []kernel.PendingInterrupt  `json:"interrupts,omitempty"`
	Cached     bool                       `json:"cached,omitempty"`
	Namespace  []string                   `json:"namespace,omitempty"`
}

// stream runs the thread, writing its events as Server-Sent Events. The
// run continues when the client goes away (finished tasks are recorded
// either way); events are then dropped.
func (h *handler) stream(w http.ResponseWriter, req *http.Request, cfg kernel.Config, in *kernel.Input) {
	fl, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, errors.New("streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	gone := req.Context().Done()
	send := func(name string, v any) {
		select {
		case <-gone:
			return
		default:
		}
		b, _ := json.Marshal(v)
		_, _ = w.Write([]byte("event: " + name + "\ndata: "))
		_, _ = w.Write(b)
		_, _ = w.Write([]byte("\n\n"))
		fl.Flush()
	}
	cfg.Debug, cfg.Subgraphs = true, true
	res, err := h.r.Stream(context.WithoutCancel(req.Context()), cfg, in, func(ev kernel.Event) error {
		var ws map[string]json.RawMessage
		for _, w := range ev.Writes {
			if ws == nil {
				ws = map[string]json.RawMessage{}
			}
			ws[w.Channel] = w.Value
		}
		send(string(ev.Kind), streamEvent{Kind: ev.Kind, Step: ev.Step, Node: ev.Node, TaskID: ev.TaskID, Writes: ws,
			Value: ev.Value, Interrupts: ev.Interrupts, Cached: ev.Cached, Namespace: ev.Namespace})
		return nil
	})
	if err != nil {
		send("error", map[string]string{"error": err.Error()})
		return
	}
	send("done", map[string]any{"checkpoint_id": res.CheckpointID, "interrupted": res.Interrupted()})
}

func limitOf(req *http.Request, def int) int {
	if n, err := strconv.Atoi(req.URL.Query().Get("limit")); err == nil && n > 0 {
		return min(n, 1000)
	}
	return def
}

func statusOf(err error) int {
	switch {
	case errors.Is(err, kernel.ErrNoThread), errors.Is(err, checkpoint.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, kernel.ErrThreadBusy):
		return http.StatusConflict
	}
	return http.StatusBadRequest
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
