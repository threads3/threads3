package serve

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/internal/jsonnum"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// Handler returns the REST/SSE adapter.
func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /v1/agents", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeRead) {
			s.handleAgents(w)
		}
	})
	m.HandleFunc("POST /v1/threads", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeWrite) {
			s.handleCreateThread(w, r)
		}
	})
	m.HandleFunc("GET /v1/threads/{id}", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeRead) {
			s.handleThread(w, r)
		}
	})
	m.HandleFunc("POST /v1/threads/{id}/runs", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeWrite) {
			s.handleRun(w, r)
		}
	})
	m.HandleFunc("GET /v1/threads/{id}/runs", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeRead) {
			s.handleRuns(w, r)
		}
	})
	m.HandleFunc("GET /v1/threads/{id}/runs/{run}", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeRead) {
			s.handleRunState(w, r)
		}
	})
	m.HandleFunc("DELETE /v1/threads/{id}/runs/{run}", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeWrite) {
			s.handleCancel(w, r)
		}
	})
	m.HandleFunc("POST /v1/threads/{id}/resume", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeApprove) {
			s.handleResume(w, r)
		}
	})
	m.HandleFunc("POST /v1/threads/{id}/reconcile", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeApprove) {
			s.handleReconcile(w, r)
		}
	})
	m.HandleFunc("POST /v1/threads/{id}/steer", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeWrite) {
			s.handleSteer(w, r)
		}
	})
	m.HandleFunc("POST /v1/threads/{id}/fork", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeWrite) {
			s.handleFork(w, r)
		}
	})
	m.HandleFunc("GET /v1/threads/{id}/entries", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeRead) {
			s.handleEntries(w, r)
		}
	})
	m.HandleFunc("GET /v1/threads/{id}/entries/stream", func(w http.ResponseWriter, r *http.Request) {
		if s.authorize(w, r, ScopeRead) {
			s.handleEntriesStream(w, r)
		}
	})
	if s.surfaceEnabled(SurfaceResponses) {
		m.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeWrite) {
				s.handleResponses(w, r)
			}
		})
	}
	if s.surfaceEnabled(SurfaceAGUI) {
		m.HandleFunc("POST /v1/agui/{agent}", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeWrite) {
				s.handleAGUI(w, r)
			}
		})
	}
	if s.surfaceEnabled(SurfaceA2A) {
		m.HandleFunc("GET /v1/a2a/{agent}/agent-card", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleA2ACard(w, r)
			}
		})
		m.HandleFunc("POST /v1/a2a/{agent}/rpc", s.handleA2ARPC)
	}
	if s.surfaceEnabled(SurfaceDev) {
		ui := devUIHandler()
		m.HandleFunc("GET /v1/dev", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/v1/dev/", http.StatusTemporaryRedirect)
		})
		m.Handle("GET /v1/dev/", ui)
		m.HandleFunc("GET /v1/dev/threads", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevThreads(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/tree", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevTree(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/timeline", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevTimeline(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/context", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevContext(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/model-io", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevModelIO(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/usage", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevUsage(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/approvals", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevApprovals(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/compare", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevCompare(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/workflow", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevWorkflow(w, r)
			}
		})
		m.HandleFunc("GET /v1/dev/threads/{id}/extensions", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeRead) {
				s.handleDevExtensions(w, r)
			}
		})
		m.HandleFunc("POST /v1/dev/threads/{id}/fork", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeWrite) {
				if !s.cfg.DevWrite {
					writeJSON(w, http.StatusForbidden, map[string]string{"error": "dev writes disabled"})
					return
				}
				s.handleFork(w, r)
			}
		})
		m.HandleFunc("POST /v1/dev/threads/{id}/resume", func(w http.ResponseWriter, r *http.Request) {
			if s.authorize(w, r, ScopeApprove) {
				if !s.cfg.DevWrite {
					writeJSON(w, http.StatusForbidden, map[string]string{"error": "dev writes disabled"})
					return
				}
				s.handleResume(w, r)
			}
		})
	}
	if s.surfaceEnabled(SurfaceTriggers) {
		m.HandleFunc("POST /v1/triggers/{trigger}", s.handleTrigger)
	}
	if s.surfaceEnabled(SurfaceJSONRPC) {
		m.HandleFunc("GET /v1/rpc", s.handleRPC)
	}
	if s.surfaceEnabled(SurfaceREST) {
		return m
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/agents" || r.URL.Path == "/v1/threads" || strings.HasPrefix(r.URL.Path, "/v1/threads/") {
			http.NotFound(w, r)
			return
		}
		m.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type errBadRequest string

func (e errBadRequest) Error() string { return string(e) }

type errConflict string

func (e errConflict) Error() string { return string(e) }

func writeErr(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	var nf errNotFound
	var bad errBadRequest
	var conflict errConflict
	if errors.As(err, &nf) || errors.Is(err, log.ErrNotFound) {
		status = http.StatusNotFound
	} else if errors.Is(err, ErrQuotaExceeded) {
		status = http.StatusTooManyRequests
	} else if errors.Is(err, ErrQueueFull) || errors.Is(err, ErrQueueClosed) {
		status = http.StatusServiceUnavailable
	} else if errors.As(err, &bad) || errors.Is(err, log.ErrInvalid) || strings.Contains(err.Error(), "invalid") {
		status = http.StatusBadRequest
	} else if errors.As(err, &conflict) || errors.Is(err, log.ErrExists) || errors.Is(err, ErrWorkerAssignmentConflict) || errors.Is(err, ErrWorkerAssignmentRevoked) || errors.Is(err, ErrWorkerAssignmentMigrating) {
		status = http.StatusConflict
	}
	if status == http.StatusInternalServerError {
		writeJSON(w, status, map[string]string{"error": "internal server error"})
		return
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func (s *Server) threadAgent(ctx context.Context, thread, requested string) (string, error) {
	info, err := s.cfg.Store.Stat(ctx, thread)
	if err != nil {
		return "", err
	}
	registered := info.Header.Meta["agent"]
	if requested == "" {
		if registered == "" {
			return "", errBadRequest("agent is required for a thread without registered agent metadata")
		}
		return registered, nil
	}
	if registered != "" && registered != requested {
		return "", errConflict("thread belongs to agent " + registered)
	}
	return requested, nil
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || !strings.EqualFold(mt, "application/json") {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Content-Type must be application/json"})
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
	// Interface-valued approval answers are wire JSON, not float64 application
	// state. UseNumber keeps large integers exact until durable.Resume stores
	// the answer; typed struct fields still decode into their declared types.
	dec.UseNumber()
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return false
	}
	return true
}

func (s *Server) requestTenant(r *http.Request) string {
	if s.cfg.Auth == nil {
		return "local"
	}
	p, err := s.cfg.Auth.Authenticate(r.Context(), r)
	if err != nil {
		return ""
	}
	return p.Tenant
}

func (s *Server) requestUser(r *http.Request) string {
	if s.cfg.Auth == nil {
		return ""
	}
	p, err := s.cfg.Auth.Authenticate(r.Context(), r)
	if err != nil {
		return ""
	}
	return p.User
}

func (s *Server) handleAgents(w http.ResponseWriter) {
	writeJSON(w, 200, map[string]any{"agents": s.cfg.Agents.Catalog()})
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
	if req.Agent == "" {
		writeErr(w, errBadRequest("agent is required"))
		return
	}
	if s.cfg.Auth != nil && req.ID == "" {
		p, err := s.cfg.Auth.Authenticate(r.Context(), r)
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
			return
		}
		req.ID = p.Tenant + "/" + p.User + "/" + id.New("thread")
	}
	if req.ID != "" && !s.authorizeThreadID(w, r, req.ID) {
		return
	}
	if _, ok := s.cfg.Agents.registration(req.Agent); !ok {
		writeErr(w, errNotFound("agent"))
		return
	}
	h, err := s.createThread(r.Context(), req.Agent, req.ID, nil)
	if err != nil {
		writeErr(w, err)
		return
	}
	id := h.Header().ID
	_ = h.Close()
	writeJSON(w, 201, map[string]any{"id": id, "agent": req.Agent})
}

func (s *Server) handleThread(w http.ResponseWriter, r *http.Request) {
	thread := r.PathValue("id")
	info, err := s.cfg.Store.Stat(r.Context(), thread)
	if err != nil {
		writeErr(w, err)
		return
	}
	status, pending, err := s.projectThread(r.Context(), thread)
	if err != nil {
		writeErr(w, err)
		return
	}
	if active := s.activeRunStatus(r.Context(), thread); active != "" && status != "outcome_unknown" {
		status = active
	}
	view := map[string]any{"id": info.Header.ID, "agent": info.Header.Meta["agent"], "entries": info.Entries, "updated": info.Updated, "parent": info.Header.Parent, "forked_at": info.Header.ForkedAt, "status": status, "pending": pending}
	if queue, ok := s.cfg.Queue.(ResumeListingQueue); ok && len(pending) > 0 {
		projectSubmittedAnswers(r.Context(), queue, thread, pending, view)
	}
	writeJSON(w, 200, view)
}

// A worker can be busy with another thread after the operator has already
// submitted an answer. Keep the log projection intact, exposing only keys
// that the reader can already see as ordinary awaits on this branch.
func projectSubmittedAnswers(ctx context.Context, queue ResumeListingQueue, thread string, pending []durable.Pending, view map[string]any) {
	visible := make(map[string]bool)
	for _, item := range pending {
		if !item.Unknown && item.Key != "" {
			visible[item.Key] = true
		}
	}
	if len(visible) == 0 {
		return
	}
	keys, err := queue.QueuedAnswerKeys(ctx, thread)
	if err != nil {
		view["submitted_answers_unavailable"] = true
		return
	}
	submitted := make([]string, 0)
	for _, key := range keys {
		if visible[key] {
			submitted = append(submitted, key)
			delete(visible, key)
		}
	}
	view["submitted_answers"] = submitted
}

func (s *Server) activeRunStatus(ctx context.Context, thread string) string {
	type ref struct {
		id     string
		status string
	}
	s.mu.Lock()
	refs := make([]ref, 0)
	for _, r := range s.runs {
		if r.task.Thread == thread {
			refs = append(refs, ref{id: r.id, status: r.status})
		}
	}
	s.mu.Unlock()
	shared, recording := s.cfg.Queue.(RunRecordingQueue)
	queued := false
	for _, ref := range refs {
		status := ref.status
		if recording {
			run, err := shared.Run(ctx, ref.id)
			if err == nil {
				status = run.Status
			}
		}
		if status == "running" {
			return "running"
		}
		if status == "queued" {
			queued = true
		}
	}
	if queued {
		return "queued"
	}
	return ""
}

// effectInfoWithInput adds the original assistant tool-call input to the
// small durable effect metadata when the thread history contains that call.
// Existing logs predate any richer effect metadata, and durable records must
// stay compact, so this enrichment is a read projection rather than a rewrite
// of framework execution state. The input member is spliced without a decoded
// intermediate, preserving exact large-integer spellings for audit review; if
// the metadata is malformed or already carries input, the authoritative
// effect bytes are left unchanged.
func effectInfoWithInput(info, input json.RawMessage) json.RawMessage {
	if len(input) == 0 || !json.Valid(input) {
		return info
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(info, &object); err != nil || object == nil {
		return info
	}
	if _, exists := object["input"]; exists {
		return info
	}
	trimmed := bytes.TrimSpace(info)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return info
	}
	prefix := bytes.TrimSpace(trimmed[:len(trimmed)-1])
	out := make([]byte, 0, len(prefix)+len(input)+len(`"input":`)+2)
	out = append(out, prefix...)
	if len(prefix) == 0 || prefix[len(prefix)-1] != '{' {
		out = append(out, ',')
	}
	out = append(out, `"input":`...)
	out = append(out, input...)
	out = append(out, '}')
	return out
}

func (s *Server) projectThread(ctx context.Context, thread string) (string, []durable.Pending, error) {
	h, err := s.cfg.Store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return "", nil, err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return "", nil, err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return "", nil, err
	}
	awaits := map[string]log.AwaitData{}
	effects := map[string]struct {
		data  log.EffectData
		id    string
		input json.RawMessage
	}{}
	// Durable effect starts deliberately carry only small routing metadata.
	// The exact tool input already exists once in the assistant tool-use
	// message; collect those raw inputs here so the projection can expose the
	// command or external payload an operator must inspect without duplicating
	// potentially large input into every effect-start record. Keep the values
	// as raw JSON: they are audit input, and decoding them into interface{}
	// would round large integers before a console or SDK client could read the
	// original spelling.
	toolInputs := map[string]json.RawMessage{}
	var order []string
	open := func(key string) {
		for _, existing := range order {
			if existing == key {
				return
			}
		}
		order = append(order, key)
	}
	for _, e := range path {
		switch e.Type {
		case log.Message.Name(), log.Injected.Name():
			var message schema.Message
			if e.Type == log.Message.Name() {
				d, err := log.Message.Decode(e)
				if err != nil {
					return "", nil, err
				}
				message = d
			} else {
				d, err := log.Injected.Decode(e)
				if err != nil {
					return "", nil, err
				}
				message = d.Message
			}
			for _, block := range message.Content {
				switch {
				case block.Type == schema.BlockToolUse && message.Role == schema.RoleAssistant && block.ToolCallID != "" && len(block.Input) != 0:
					toolInputs[block.ToolCallID] = append(json.RawMessage(nil), block.Input...)
				case block.Type == schema.BlockToolResult && block.ToolCallID != "":
					// Inputs are review context only until their call has a
					// recorded result. Dropping answered calls keeps one large
					// thread projection from retaining every historical file
					// write or shell command merely to serve one unknown effect.
					delete(toolInputs, block.ToolCallID)
				}
			}
		case log.Await.Name():
			d, err := log.Await.Decode(e)
			if err != nil {
				return "", nil, err
			}
			awaits[d.Key] = d
			open(d.Key)
		case log.Resume.Name():
			d, err := log.Resume.Decode(e)
			if err != nil {
				return "", nil, err
			}
			delete(awaits, d.Key)
		case log.Effect.Name():
			d, err := log.Effect.Decode(e)
			if err != nil {
				return "", nil, err
			}
			if d.Phase == log.EffectPhaseStarted {
				// Capture the input visible at this start entry rather than
				// looking up call_id after the scan: model-generated IDs are only
				// unique within one assistant reply and can recur in later turns.
				// The effect started after its assistant message, so the current
				// mapping is the nearest preceding use of that ID on this branch.
				var meta struct {
					CallID string `json:"call_id"`
				}
				input := json.RawMessage(nil)
				if json.Unmarshal(d.Info, &meta) == nil && meta.CallID != "" {
					input = append(json.RawMessage(nil), toolInputs[meta.CallID]...)
				}
				effects[d.Key] = struct {
					data  log.EffectData
					id    string
					input json.RawMessage
				}{data: d, id: e.ID, input: input}
				open(d.Key)
			} else {
				delete(effects, d.Key)
			}
		case log.Reconcile.Name():
			d, err := log.Reconcile.Decode(e)
			if err != nil {
				return "", nil, err
			}
			delete(effects, d.Key)
		}
	}
	pending := make([]durable.Pending, 0, len(awaits)+len(effects))
	visibleAwaits := 0
	inputWaiting := false
	for _, key := range order {
		if a, ok := awaits[key]; ok {
			if strings.HasPrefix(key, "agent/input/") {
				inputWaiting = true
				continue
			}
			visibleAwaits++
			pending = append(pending, durable.Pending{Key: key, Prompt: a.Prompt})
			continue
		}
		if e, ok := effects[key]; ok {
			pending = append(pending, durable.Pending{Key: key, Unknown: true, Effect: effectInfoWithInput(e.data.Info, e.input), EffectID: e.id})
		}
	}
	status := "unknown"
	switch {
	case len(effects) > 0:
		status = "outcome_unknown"
	case visibleAwaits > 0:
		status = "paused"
	case inputWaiting || len(path) == 0:
		status = "ready"
	}
	return status, pending, nil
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
	if req.Prompt != "" && len(req.Messages) != 0 {
		writeErr(w, errBadRequest("prompt and messages are mutually exclusive"))
		return
	}
	if req.Prompt == "" && len(req.Messages) == 0 {
		writeErr(w, errBadRequest("prompt or messages is required"))
		return
	}
	agentName, err := s.threadAgent(r.Context(), thread, req.Agent)
	if err != nil {
		writeErr(w, err)
		return
	}
	in := agent.Input{Messages: req.Messages}
	if req.Prompt != "" {
		in = agent.Prompt(req.Prompt)
	}
	if r.URL.Query().Get("stream") == "true" {
		quota, err := s.admitQuota(r.Context(), s.requestTenant(r), agentName, thread)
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
		from, ok := sseCursor(w, r)
		if !ok {
			return
		}
		seq := a.Stream(r.Context(), thread, in)
		if from >= 0 {
			seq = a.StreamFrom(r.Context(), thread, in, from)
		}
		result := s.writeSSE(w, seq)
		tokens = runTokens(&Run{Result: result})
		return
	}
	runID, err := s.EnqueueRunFor(r.Context(), s.requestTenant(r), agentName, thread, in)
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

func sseCursor(w http.ResponseWriter, r *http.Request) (int64, bool) {
	last := r.Header.Get("Last-Event-ID")
	if last == "" {
		return -1, true
	}
	from, err := strconv.ParseInt(last, 10, 64)
	if err != nil || from < 0 {
		writeErr(w, errBadRequest("invalid Last-Event-ID"))
		return 0, false
	}
	return from, true
}

func (s *Server) writeSSE(w http.ResponseWriter, seq iter.Seq2[agent.Event, error]) *agent.Result {
	fl, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, errors.New("serve: streaming unsupported"))
		return nil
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
	var result *agent.Result
	for ev, err := range seq {
		if ev.Kind == agent.EventResult {
			result = ev.Result
		}
		if err != nil {
			write(-1, "error", map[string]string{"error": err.Error()})
			return result
		}
		id := ev.Seq
		if ev.Kind != agent.EventMessage || ev.Task != "" {
			id = -1
		}
		write(id, string(ev.Kind), ev)
	}
	return result
}

const (
	// entryStreamPollInterval is deliberately small enough to feel live in an
	// operator console but large enough that an idle SQL database is not turned
	// into a spin loop. SQL stores have no cross-process notification primitive
	// in the portable database/sql contract, so the stream is a server-side
	// follower of the same durable log rather than a second source of truth.
	entryStreamPollInterval = 500 * time.Millisecond
	entryStreamHeartbeat    = 15 * time.Second
	entryStreamBatch        = 500
)

// handleEntriesStream follows one durable thread log as server-sent events.
// Unlike invocation SSE, it is not tied to the lifecycle or process of one
// run: entries appended by any worker sharing the store become visible when
// the read-only handle observes them. Event ids are exact contiguous entry
// sequence numbers, so standard Last-Event-ID reconnection can resume without
// duplicating entries that the client already received. This is intentionally
// a live operator view, not a crash-proof replication protocol: log stores may
// expose entries before their Flush barrier, just as invocation SSE does.
func (s *Server) handleEntriesStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		// Go's method patterns intentionally match HEAD for GET. That default is
		// correct for finite responses but wrong for a follower: net/http would
		// hide the body while the handler kept polling and occupying the
		// connection. Require an explicit GET so HEAD fails immediately instead
		// of becoming an invisible stream.
		w.Header().Set("Allow", http.MethodGet)
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	from := int64(0)
	var err error
	if v := r.URL.Query().Get("from"); v != "" {
		from, err = strconv.ParseInt(v, 10, 64)
		if err != nil || from < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid from"})
			return
		}
	}
	if last := r.Header.Get("Last-Event-ID"); last != "" {
		// SSE's cursor names the last event the client did receive, while the
		// entries API names the first offset it wants. Convert exactly once here
		// so reconnecting after entry N starts at N+1 rather than repeating N.
		from, err = strconv.ParseInt(last, 10, 64)
		if err != nil || from < 0 || from == int64(1<<63-1) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid Last-Event-ID"})
			return
		}
		from++
	}
	fl, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, errors.New("serve: streaming unsupported"))
		return
	}
	thread := r.PathValue("id")
	rangeReader, useRange := s.cfg.Store.(log.RangeReader)
	var h log.Handle
	var pending []log.Entry
	hasPending := false
	if useRange {
		// Validate existence and read the first batch before committing to
		// SSE headers. RangeReader itself distinguishes a missing thread from
		// an empty/end-of-log range, so no separate Stat or probe read is
		// needed; reusing this batch also avoids charging the follower for the
		// same rows twice.
		pending, err = rangeReader.ReadEntries(r.Context(), thread, from, entryStreamBatch)
		if err != nil {
			writeErr(w, err)
			return
		}
		hasPending = true
	} else {
		// JSONL and custom stores without RangeReader keep the historical
		// handle fallback. That fallback may retain the observed thread in the
		// handle, but it remains the correct portable representation.
		h, err = s.cfg.Store.Open(r.Context(), thread, log.ReadOnly)
		if err != nil {
			writeErr(w, err)
			return
		}
		defer h.Close()
	}
	readEntries := func(ctx context.Context, from int64, n int) ([]log.Entry, error) {
		if useRange {
			return rangeReader.ReadEntries(ctx, thread, from, n)
		}
		return h.Read(ctx, from, n)
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	// Disable proxy buffering where the proxy honors this conventional header;
	// otherwise an operator transcript can appear frozen behind an intermediary
	// even though the server flushed every event.
	w.Header().Set("X-Accel-Buffering", "no")
	write := func(id int64, event string, data any) bool {
		raw, err := json.Marshal(data)
		if err != nil {
			return false
		}
		if id >= 0 {
			if _, err := fmt.Fprintf(w, "id: %d\n", id); err != nil {
				return false
			}
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, raw); err != nil {
			return false
		}
		fl.Flush()
		return true
	}
	// A comment establishes the response immediately even for an empty thread,
	// and retry gives EventSource clients a bounded reconnect delay. Custom
	// fetch clients can ignore both without affecting the entry events.
	if _, err := fmt.Fprintf(w, ": entries stream\nretry: 1000\n\n"); err != nil {
		return
	}
	fl.Flush()

	poll := time.NewTicker(entryStreamPollInterval)
	defer poll.Stop()
	lastActivity := time.Now()
	for {
		var entries []log.Entry
		if hasPending {
			entries = pending
			pending = nil
			hasPending = false
		} else {
			entries, err = readEntries(r.Context(), from, entryStreamBatch)
		}
		if err != nil {
			// Once headers are sent the transport cannot represent a clean HTTP
			// failure. An SSE error event lets the client drop the cursor/cache
			// decision honestly instead of mistaking a truncated follow stream
			// for a quiet thread.
			_ = write(-1, "error", map[string]string{"error": err.Error()})
			return
		}
		for _, entry := range entries {
			if !write(entry.Seq, "entry", entry) {
				return
			}
			from = entry.Seq + 1
			lastActivity = time.Now()
		}
		if len(entries) == entryStreamBatch {
			// Drain a backlog before sleeping. A worker can append several
			// durable execution records per model step; limiting every batch
			// without this loop would make a busy thread fall further behind
			// merely because the stream is bounded.
			select {
			case <-r.Context().Done():
				return
			default:
			}
			continue
		}
		select {
		case <-r.Context().Done():
			return
		case <-poll.C:
			// A separate heartbeat ticker would lose every select race to the
			// much shorter poll ticker. Instead, use idle polls as the clock and
			// emit a comment only when no entry has been written for the full
			// heartbeat interval.
			if time.Since(lastActivity) >= entryStreamHeartbeat {
				if _, err := fmt.Fprintf(w, ": heartbeat\n\n"); err != nil {
					return
				}
				fl.Flush()
				lastActivity = time.Now()
			}
		}
	}
}

func (s *Server) handleRuns(w http.ResponseWriter, r *http.Request) {
	runs, err := s.Runs(r.Context(), r.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"runs": runs})
}

func (s *Server) handleRunState(w http.ResponseWriter, r *http.Request) {
	run, err := s.Run(r.Context(), r.PathValue("id"), r.PathValue("run"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, run)
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	if err := s.CancelRun(r.Context(), r.PathValue("id"), r.PathValue("run")); err != nil {
		writeErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleResume(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Agent      string         `json:"agent"`
		Answers    map[string]any `json:"answers"`
		Background bool           `json:"background,omitempty"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.Answers != nil {
		// REST decoding uses json.Number to preserve large integers exactly.
		// Normalize mathematically integral spellings before the answer becomes
		// durable so an edited integer argument such as 12.0 reaches the typed
		// tool decoder in the integer spelling its derived schema accepts.
		req.Answers = jsonnum.NormalizeIntegers(req.Answers).(map[string]any)
	}
	agentName, err := s.threadAgent(r.Context(), r.PathValue("id"), req.Agent)
	if err != nil {
		writeErr(w, err)
		return
	}
	background := req.Background || r.URL.Query().Get("background") == "true"
	if background && r.URL.Query().Get("stream") == "true" {
		writeErr(w, errBadRequest("background and stream are mutually exclusive"))
		return
	}
	if background {
		// A resume can execute a long coding workflow. In background mode the
		// answer and continuation become queue work owned by the service rather
		// than work secretly scoped to the lifetime of this HTTP request. Empty
		// answers are meaningful here: they continue recovery after the answer
		// write succeeded but an earlier continuation was interrupted.
		runID, err := s.EnqueueResumeAs(r.Context(), s.requestTenant(r), s.requestUser(r), agentName, r.PathValue("id"), req.Answers)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 202, map[string]any{"run": runID})
		return
	}
	quota, err := s.admitQuota(r.Context(), s.requestTenant(r), agentName, r.PathValue("id"))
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
	if r.URL.Query().Get("stream") == "true" {
		from, ok := sseCursor(w, r)
		if !ok {
			return
		}
		seq := a.ResumeStream(r.Context(), r.PathValue("id"), req.Answers)
		if from >= 0 {
			seq = a.ResumeStreamFrom(r.Context(), r.PathValue("id"), req.Answers, from)
		}
		result := s.writeSSE(w, seq)
		tokens = runTokens(&Run{Result: result})
		return
	}
	res, err := a.Resume(r.Context(), r.PathValue("id"), req.Answers)
	tokens = runTokens(&Run{Result: res})
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, res)
}

func (s *Server) handleReconcile(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Agent      string `json:"agent"`
		Key        string `json:"key"`
		Background bool   `json:"background,omitempty"`
		Verdict    struct {
			Applied  *bool           `json:"applied"`
			Result   json.RawMessage `json:"result,omitempty"`
			Note     string          `json:"note,omitempty"`
			WriteID  string          `json:"write_id,omitempty"`
			EffectID string          `json:"effect_id,omitempty"`
		} `json:"verdict"`
	}
	if !decode(w, r, &req) {
		return
	}
	agentName, err := s.threadAgent(r.Context(), r.PathValue("id"), req.Agent)
	if err != nil {
		writeErr(w, err)
		return
	}
	if req.Verdict.Applied == nil {
		writeErr(w, errBadRequest("verdict.applied is required"))
		return
	}
	wireVerdict := ReconcileVerdict{Applied: *req.Verdict.Applied, Result: req.Verdict.Result, Note: req.Verdict.Note, WriteID: req.Verdict.WriteID, EffectID: req.Verdict.EffectID}
	input := ReconcileInput{Key: req.Key, Verdict: wireVerdict}
	if err := validateReconcileInput(input); err != nil {
		writeErr(w, err)
		return
	}
	if req.Background || r.URL.Query().Get("background") == "true" {
		// Reconciliation both writes an immutable audit verdict and continues a
		// potentially long workflow. Background admission makes that composite
		// operation queue-owned, so an HTTP disconnect cannot strand it between
		// the verdict write and the continuation, and a pure control plane can
		// hand execution to a worker instead of running tools locally.
		runID, err := s.EnqueueReconcileAs(r.Context(), s.requestTenant(r), s.requestUser(r), agentName, r.PathValue("id"), req.Key, wireVerdict)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 202, map[string]any{"run": runID})
		return
	}
	quota, err := s.admitQuota(r.Context(), s.requestTenant(r), agentName, r.PathValue("id"))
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
	verdict, err := durableReconcileVerdict(wireVerdict)
	if err != nil {
		writeErr(w, errBadRequest("invalid verdict.result"))
		return
	}
	res, err := a.Reconcile(r.Context(), r.PathValue("id"), req.Key, verdict)
	tokens = runTokens(&Run{Result: res})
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
	agentName, err := s.threadAgent(r.Context(), r.PathValue("id"), req.Agent)
	if err != nil {
		writeErr(w, err)
		return
	}
	a, err := s.agent(r.Context(), agentName)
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
	if s.cfg.Auth != nil {
		if req.ID == "" {
			p, err := s.cfg.Auth.Authenticate(r.Context(), r)
			if err != nil {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
				return
			}
			req.ID = p.Tenant + "/" + p.User + "/" + id.New("thread")
		}
		if !s.authorizeThreadID(w, r, req.ID) {
			return
		}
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
	if req.At != "" {
		all, err := log.All(r.Context(), src)
		if err != nil {
			writeErr(w, err)
			return
		}
		path, err := log.Path(all, src.Leaf())
		if err != nil {
			writeErr(w, err)
			return
		}
		var target log.Entry
		for _, e := range path {
			if e.ID == req.At {
				target = e
				break
			}
		}
		if target.ID == "" {
			writeErr(w, errBadRequest("fork target is not on the active branch"))
			return
		}
		switch target.Type {
		case log.Step.Name(), log.Await.Name(), log.Effect.Name(), log.Reconcile.Name():
		default:
			writeErr(w, errBadRequest("fork target must be a durable execution boundary"))
			return
		}
	}
	h, err := log.Fork(r.Context(), s.cfg.Store, src, req.At, log.Header{ID: req.ID, Meta: meta})
	if err != nil {
		writeErr(w, err)
		return
	}
	id := h.Header().ID
	if err := h.Close(); err != nil {
		writeErr(w, err)
		return
	}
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
