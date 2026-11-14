// Package server exposes a runtime.Engine over HTTP/SSE as described by
// the design contract §4.2–§4.3: token auth, CORS allow-list, idempotent
// run submission and a resumable event stream.
package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/framework/a2a"
	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/remote"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/trigger"
)

// Config configures the HTTP handler.
type Config struct {
	Engine *runtime.Engine
	// Agents maps names to definitions; run requests reference agents by
	// name — arbitrary definitions are never accepted over the wire.
	Agents map[string]agent.Definition
	// Token is the shared Bearer credential; its scope is "local" and its
	// actor is "http".
	Token string
	// Authenticate, when set, overrides token auth and returns the
	// request's scope and actor.
	Authenticate func(r *http.Request) (scope, actor string, err error)
	// CORSOrigins is the Origin allow-list. Requests carrying a foreign
	// Origin are rejected with 403; listed origins get CORS headers and
	// preflight handling.
	CORSOrigins []string
	// MaxBodyBytes bounds request bodies; zero defaults to 10 MiB.
	MaxBodyBytes int64
	// PingInterval is the SSE keep-alive comment period; zero defaults
	// to 15s.
	PingInterval time.Duration
	Logger       *slog.Logger
	// Devices enables remote execution: user routes /v1/devices and the
	// device channel /v1/device/* (device-token auth). Nil disables.
	Devices *remote.Hub
	// A2A exposes an agent over the A2A JSON-RPC binding at POST /a2a/v1
	// (bearer auth) with its card at /.well-known/agent-card.json
	// (public). Nil disables.
	A2A *a2a.Server
	// Triggers enables /v1/triggers (user auth) and webhook deliveries at
	// POST /v1/hooks/{id} (hook-token auth). Nil disables.
	Triggers *trigger.Manager
	// AgentSource resolves agents by name at request time (e.g. a
	// versioned registry); when set it takes precedence over Agents.
	AgentSource AgentSource
	// Mounts are extra handlers behind the same authentication; the
	// first whose Prefix matches the path wins (checked before the
	// built-in routes). Use ScopeFrom/ActorFrom in the handler.
	Mounts []Mount
	// Public are unauthenticated handlers (e.g. static UI assets) by
	// path prefix. They must never expose state.
	Public []Mount
}

// Mount routes a path prefix to a handler.
type Mount struct {
	Prefix  string
	Handler http.Handler
	// Exact matches only a path equal to Prefix instead of the prefix
	// tree.
	Exact bool
}

func (m Mount) matches(path string) bool {
	if m.Exact {
		return path == m.Prefix
	}
	return strings.HasPrefix(path, m.Prefix)
}

// WriteError renders err in the server's standard error envelope with
// the matching HTTP status; mounted handlers use it to stay consistent.
func WriteError(w http.ResponseWriter, r *http.Request, err error) {
	(&srv{}).writeErr(w, r, err)
}

// ScopeFrom returns the authenticated scope of a request context.
func ScopeFrom(ctx context.Context) string { v, _ := ctx.Value(scopeKey).(string); return v }

// ActorFrom returns the authenticated actor of a request context.
func ActorFrom(ctx context.Context) string { v, _ := ctx.Value(actorKey).(string); return v }

// AgentInfo describes an available agent.
type AgentInfo struct {
	Name    string `json:"name"`
	Version int    `json:"version,omitempty"`
	Digest  string `json:"digest"`
	Builtin bool   `json:"builtin,omitempty"`
	// Unavailable says why this instance cannot run the agent (e.g. a code
	// agent it has not registered).
	Unavailable string `json:"unavailable,omitempty"`
}

// AgentSource is a dynamic agent catalog. Clients still only reference
// agents by name; definitions never come from clients.
type AgentSource interface {
	Agent(scope, name string) (agent.Definition, bool)
	List(scope string) []AgentInfo
}

// InputAgentSource is an optional AgentSource extension for agents that
// declare run-time variable inputs: AgentWithInputs validates the inputs
// against the agent's spec and returns the rendered definition.
type InputAgentSource interface {
	AgentWithInputs(scope, name string, inputs map[string]string) (agent.Definition, error)
}

// agent resolves a named agent from AgentSource or the static map.
func (s *srv) agent(scope, name string) (agent.Definition, bool) {
	if s.cfg.AgentSource != nil {
		return s.cfg.AgentSource.Agent(scope, name)
	}
	d, ok := s.cfg.Agents[name]
	return d, ok
}

// New builds the http.Handler for cfg.
func New(cfg Config) http.Handler {
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 10 << 20
	}
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = 15 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	s := &srv{cfg: cfg}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/runs", s.postRun)
	mux.HandleFunc("GET /v1/runs", s.listRuns)
	mux.HandleFunc("GET /v1/runs/{id}", s.getRun)
	mux.HandleFunc("GET /v1/agents", s.listAgents)
	mux.HandleFunc("GET /v1/usage", s.getUsage)
	mux.HandleFunc("GET /v1/runs/{id}/events", s.getEvents)
	mux.HandleFunc("GET /v1/runs/{id}/agui", s.getAGUI)
	mux.HandleFunc("GET /v1/runs/{id}/history", s.getHistory)
	mux.HandleFunc("POST /v1/agui/{agent}", s.postAGUI)
	mux.HandleFunc("GET /v1/runs/{id}/model-io", s.listModelIO)
	mux.HandleFunc("GET /v1/runs/{id}/model-io/{xid}", s.getModelIO)
	mux.HandleFunc("POST /v1/runs/{id}/inputs", s.postRunInput)
	mux.HandleFunc("POST /v1/runs/{id}/cancel", s.postCancel)
	mux.HandleFunc("POST /v1/runs/{id}/graph-input", s.postGraphInput)
	mux.HandleFunc("POST /v1/tasks/{id}/inputs", s.postTaskInput)
	mux.HandleFunc("POST /v1/tasks/{id}/continue", s.postContinue)
	mux.HandleFunc("POST /v1/approvals/{call_id}/decisions", s.postDecision)
	mux.HandleFunc("POST /v1/approvals/decisions", s.postDecisions)
	mux.HandleFunc("POST /v1/tool-calls/{call_id}/resolutions", s.postResolution)
	mux.HandleFunc("GET /v1/tool-calls/{call_id}/reconciliations", s.getReconciliations)
	mux.HandleFunc("GET /v1/memories", s.getMemories)
	mux.HandleFunc("DELETE /v1/memories/{id}", s.deleteMemory)
	mux.HandleFunc("POST /v1/memories", s.postMemory)
	mux.HandleFunc("POST /v1/memories/consolidate", s.postConsolidate)
	if cfg.Devices != nil {
		mux.HandleFunc("POST /v1/devices", s.postDevice)
		mux.HandleFunc("GET /v1/devices", s.listDevices)
		mux.HandleFunc("DELETE /v1/devices/{id}", s.deleteDevice)
		s.deviceHandler = cfg.Devices.DeviceHandler()
	}
	if cfg.A2A != nil {
		mux.Handle("POST /a2a/v1", cfg.A2A)
	}
	if cfg.Triggers != nil {
		mux.HandleFunc("POST /v1/triggers", s.postTrigger)
		mux.HandleFunc("GET /v1/triggers", s.listTriggers)
		mux.HandleFunc("DELETE /v1/triggers/{id}", s.deleteTrigger)
	}
	mux.HandleFunc("GET /health/live", s.getLive)
	mux.HandleFunc("GET /health/ready", s.getReady)
	s.mux = mux
	return http.HandlerFunc(s.serve)
}

type srv struct {
	cfg           Config
	mux           *http.ServeMux
	deviceHandler http.Handler
}

type ctxKey struct{ name string }

var (
	scopeKey = ctxKey{"scope"}
	actorKey = ctxKey{"actor"}
	reqIDKey = ctxKey{"request_id"}
)

// serve is the outermost middleware: request id, Origin allow-list,
// preflight, and authentication (skipped for /health/*).
func (s *srv) serve(w http.ResponseWriter, r *http.Request) {
	rid := id.New("req")
	r = r.WithContext(context.WithValue(r.Context(), reqIDKey, rid))

	origin := r.Header.Get("Origin")
	if origin != "" {
		if !s.originAllowed(origin) {
			s.writeErr(w, r, schema.Errorf(schema.CodePolicyDenied,
				"origin %q not allowed", origin))
			return
		}
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Vary", "Origin")
		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Methods",
				"GET, POST, PUT, PATCH, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers",
				"Authorization, Content-Type, Idempotency-Key, Last-Event-ID")
			w.WriteHeader(http.StatusNoContent)
			return
		}
	} else if r.Method == http.MethodOptions {
		// Preflight without Origin is meaningless; treat as not found.
		s.writeErr(w, r, schema.Errorf(schema.CodeNotFound, "not found"))
		return
	}

	// The device channel authenticates with device tokens only; user
	// tokens are never accepted there (and vice versa below).
	if s.deviceHandler != nil && strings.HasPrefix(r.URL.Path, "/v1/device/") {
		s.deviceHandler.ServeHTTP(w, r)
		return
	}
	if s.cfg.Triggers != nil && r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/hooks/") {
		s.postHook(w, r) // authenticated by the per-hook token, never by user tokens
		return
	}
	if s.cfg.A2A != nil && r.Method == http.MethodGet && r.URL.Path == "/.well-known/agent-card.json" {
		s.cfg.A2A.CardHandler(w, r) // discovery is public; the card holds no secrets
		return
	}
	for _, m := range s.cfg.Public {
		if m.matches(r.URL.Path) && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
			m.Handler.ServeHTTP(w, r)
			return
		}
	}
	var scope, actor string
	if len(r.URL.Path) >= 7 && r.URL.Path[:7] == "/health" {
		// Health endpoints are unauthenticated.
	} else if s.cfg.Authenticate != nil {
		var err error
		scope, actor, err = s.cfg.Authenticate(r)
		if err != nil {
			s.writeErr(w, r, err)
			return
		}
	} else {
		tok := bearer(r)
		if tok == "" || subtle.ConstantTimeCompare(
			[]byte(tok), []byte(s.cfg.Token)) != 1 {
			s.writeErr(w, r, schema.Errorf(schema.CodeUnauthorized,
				"missing or invalid bearer token"))
			return
		}
		scope, actor = "local", "http"
	}
	ctx := context.WithValue(r.Context(), scopeKey, scope)
	ctx = context.WithValue(ctx, actorKey, actor)
	if scope != "" {
		ctx = runtime.WithScope(ctx, scope)
	}
	// multi-user hosts (Authenticate): runs act for the authenticated
	// caller unless an in-process wrapper already attributed the request
	// (e.g. an API-key gateway forwarding with the server token)
	if s.cfg.Authenticate != nil && runtime.PrincipalOf(ctx) == "" {
		ctx = runtime.WithPrincipal(ctx, actor)
	}
	for _, m := range s.cfg.Mounts {
		if m.matches(r.URL.Path) {
			m.Handler.ServeHTTP(w, r.WithContext(ctx))
			return
		}
	}
	s.mux.ServeHTTP(w, r.WithContext(ctx))
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if len(h) > 7 && h[:7] == "Bearer " {
		return h[7:]
	}
	return ""
}

func (s *srv) originAllowed(origin string) bool {
	for _, o := range s.cfg.CORSOrigins {
		if o == origin || o == "*" {
			return true
		}
	}
	return false
}

// --- helpers -----------------------------------------------------------------

func (s *srv) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if v != nil {
		json.NewEncoder(w).Encode(v)
	}
}

// writeErr renders the error envelope of §4.2.
func (s *srv) writeErr(w http.ResponseWriter, r *http.Request, err error) {
	code := schema.CodeOf(err)
	retryable := schema.IsRetryable(err)
	msg := err.Error()
	var se *schema.Error
	if errors.As(err, &se) {
		msg = se.Message
	}
	reqID, _ := r.Context().Value(reqIDKey).(string)
	s.writeJSON(w, statusOf(code), map[string]any{
		"error": map[string]any{
			"code":      code,
			"message":   msg,
			"retryable": retryable,
		},
		"request_id": reqID,
	})
}

// statusOf maps schema codes to HTTP status per §4.2.
func statusOf(c schema.Code) int {
	switch c {
	case schema.CodeNotFound:
		return http.StatusNotFound
	case schema.CodeInvalidInput:
		return http.StatusBadRequest
	case schema.CodePolicyDenied:
		return http.StatusForbidden
	case schema.CodeStateConflict, schema.CodeTaskBusy:
		return http.StatusConflict
	case schema.CodeUnauthorized:
		return http.StatusUnauthorized
	default:
		return http.StatusInternalServerError
	}
}

func (s *srv) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput,
				"request body exceeds %d bytes", s.cfg.MaxBodyBytes))
		} else {
			s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput,
				"invalid JSON: %v", err))
		}
		return false
	}
	return true
}

// blocks accepts a JSON string or an array of schema.Block.
type blocks []schema.Block

func (b *blocks) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		*b = runtime.TextInput(s)
		return nil
	}
	var bs []schema.Block
	if err := json.Unmarshal(data, &bs); err != nil {
		return fmt.Errorf("input must be a string or an array of blocks")
	}
	*b = bs
	return nil
}

func actorOf(r *http.Request) string {
	a, _ := r.Context().Value(actorKey).(string)
	return a
}

// --- handlers ---------------------------------------------------------------

func (s *srv) postRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Agent       string            `json:"agent"`
		TaskID      string            `json:"task_id,omitempty"`
		Input       blocks            `json:"input"`
		Environment string            `json:"environment,omitempty"`
		Inputs      map[string]string `json:"inputs"`
		// MultitaskStrategy: reject (default) | enqueue | steer | interrupt | rollback
		MultitaskStrategy string `json:"multitask_strategy,omitempty"`
		// Fork starts a new task from a run's history before a user message
		// (optionally with edits, interrupting an active source); no task_id.
		Fork *runtime.ForkFrom `json:"fork,omitempty"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	runScope, _ := r.Context().Value(scopeKey).(string)
	var def agent.Definition
	if len(body.Inputs) > 0 {
		src, ok := s.cfg.AgentSource.(InputAgentSource)
		if !ok {
			s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput,
				"inputs are not supported by this agent source"))
			return
		}
		var err error
		def, err = src.AgentWithInputs(runScope, body.Agent, body.Inputs)
		if err != nil {
			s.writeErr(w, r, err)
			return
		}
	} else {
		var ok bool
		def, ok = s.agent(runScope, body.Agent)
		if !ok {
			s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput,
				"unknown agent %q", body.Agent))
			return
		}
	}
	if body.Environment != "" {
		scope, _ := r.Context().Value(scopeKey).(string)
		if s.cfg.Devices == nil {
			s.writeErr(w, r, schema.Errorf(schema.CodeCapabilityMissing, "remote environments are not enabled on this server"))
			return
		}
		if _, ok := s.cfg.Devices.Registry.Get(scope, body.Environment); !ok {
			s.writeErr(w, r, schema.Errorf(schema.CodeNotFound, "environment %q not found", body.Environment))
			return
		}
		def.Environment = body.Environment
	}
	ref, err := s.cfg.Engine.Submit(r.Context(), runtime.SubmitRequest{
		RequestID:  r.Header.Get("Idempotency-Key"),
		TaskID:     body.TaskID,
		Definition: def,
		Input:      body.Input,
		Multitask:  body.MultitaskStrategy,
		Fork:       body.Fork,
	})
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusCreated, ref)
}

func (s *srv) listRuns(w http.ResponseWriter, r *http.Request) {
	limit := 20
	if q := r.URL.Query().Get("limit"); q != "" {
		if n, err := strconv.Atoi(q); err == nil && n > 0 {
			limit = n
		}
	}
	runs, err := s.cfg.Engine.ListRuns(r.Context(), limit)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (s *srv) getRun(w http.ResponseWriter, r *http.Request) {
	v, err := s.cfg.Engine.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, v)
}

// getHistory lists a run's fork points (design 21 T1).
func (s *srv) getHistory(w http.ResponseWriter, r *http.Request) {
	pts, err := s.cfg.Engine.History(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"points": pts})
}

func (s *srv) getEvents(w http.ResponseWriter, r *http.Request) {
	after, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		s.serveSSE(w, r, after)
		return
	}
	runID := r.PathValue("id")
	if _, err := s.cfg.Engine.Get(r.Context(), runID); err != nil {
		s.writeErr(w, r, err)
		return
	}
	evs, err := s.cfg.Engine.ReadEvents(r.Context(), runID, after, 500)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	next := after
	for _, ev := range evs {
		if ev.Seq > next {
			next = ev.Seq
		}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"events": evs, "next_seq": next})
}

// serveSSE streams the run's events: `id: seq`, `event: type`,
// `data: <Event JSON>`; provisional events carry no id; `: ping` keep-
// alives every PingInterval; the stream closes after run.finished.
func (s *srv) serveSSE(w http.ResponseWriter, r *http.Request, after int64) {
	if last := r.Header.Get("Last-Event-ID"); last != "" {
		if n, err := strconv.ParseInt(last, 10, 64); err == nil {
			after = n // Last-Event-ID overrides after_seq
		}
	}
	// Watch before writing 200 so scope misses surface as a JSON
	// error envelope (e.g. cross-scope watch → 404).
	watch := s.cfg.Engine.Watch
	tree := r.URL.Query().Get("children") == "1"
	if tree {
		watch = s.cfg.Engine.WatchTree // descendants' events too, with path (design 22 F5)
	}
	ch, err := watch(r.Context(), r.PathValue("id"), after)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	rc.Flush()
	ping := time.NewTicker(s.cfg.PingInterval)
	defer ping.Stop()
	// ?types=message,tool,custom keeps events whose type equals or starts
	// with one of the prefixes (run.finished always passes: it ends the stream)
	var types []string
	for _, t := range strings.Split(r.URL.Query().Get("types"), ",") {
		if t = strings.TrimSpace(t); t != "" {
			types = append(types, t)
		}
	}
	keep := func(typ string) bool {
		if len(types) == 0 || typ == schema.EventRunFinished {
			return true
		}
		for _, t := range types {
			if typ == t || strings.HasPrefix(typ, t+".") {
				return true
			}
		}
		return false
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			io.WriteString(w, ": ping\n\n")
			rc.Flush()
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if !keep(ev.Type) {
				continue
			}
			if !ev.Provisional && ev.Seq > 0 && len(ev.Path) == 0 {
				fmt.Fprintf(w, "id: %d\n", ev.Seq) // resume tracks the watched run only
			}
			data, _ := json.Marshal(ev)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data)
			rc.Flush()
			if ev.Type == schema.EventRunFinished && len(ev.Path) == 0 && !tree {
				return // with children the stream closes once descendants drained
			}
		}
	}
}

func (s *srv) postRunInput(w http.ResponseWriter, r *http.Request) {
	var body struct {
		InputID string `json:"input_id,omitempty"`
		Input   blocks `json:"input"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	err := s.cfg.Engine.Steer(r.Context(), runtime.SteerInput{
		InputID: body.InputID, RunID: r.PathValue("id"),
		Content: body.Input,
	})
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusAccepted, map[string]any{"input_id": body.InputID})
}

func (s *srv) postCancel(w http.ResponseWriter, r *http.Request) {
	if err := s.cfg.Engine.Cancel(r.Context(), r.PathValue("id")); err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusAccepted, nil)
}

// postGraphInput supplies a value to a waiting graph interrupt node.
func (s *srv) postGraphInput(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Node  string          `json:"node"`
		Value json.RawMessage `json:"value"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	if body.Node == "" {
		s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput,
			"node required"))
		return
	}
	if len(body.Value) == 0 {
		body.Value = json.RawMessage(`null`)
	}
	if err := s.cfg.Engine.ProvideInput(r.Context(), r.PathValue("id"),
		body.Node, body.Value); err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusAccepted, nil)
}

func (s *srv) postTaskInput(w http.ResponseWriter, r *http.Request) {
	var body struct {
		InputID string `json:"input_id,omitempty"`
		Input   blocks `json:"input"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	ref, err := s.cfg.Engine.Enqueue(r.Context(), runtime.EnqueueInput{
		InputID: body.InputID, TaskID: r.PathValue("id"),
		Content: body.Input,
	})
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	resp := map[string]any{"input_id": body.InputID}
	if ref.RunID != "" {
		resp["run_id"] = ref.RunID
	}
	s.writeJSON(w, http.StatusAccepted, resp)
}

func (s *srv) postContinue(w http.ResponseWriter, r *http.Request) {
	ref, err := s.cfg.Engine.ContinueTask(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	resp := map[string]any{}
	if ref.RunID != "" {
		resp["run_id"] = ref.RunID
	}
	s.writeJSON(w, http.StatusOK, resp)
}

func (s *srv) postDecision(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Approve          bool   `json:"approve"`
		ExpectedVersion  int64  `json:"expected_version,omitempty"`
		ExpectedArgsHash string `json:"expected_args_hash,omitempty"`
		// Input: edited arguments to run instead (approve only).
		Input json.RawMessage `json:"input,omitempty"`
		// Message: the reviewer's reason (reject) or answer (respond).
		Message string `json:"message,omitempty"`
		// Respond: answer in the tool's place with Message (it does not run).
		Respond bool `json:"respond,omitempty"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	err := s.cfg.Engine.Decide(r.Context(), runtime.Decision{
		Input:            body.Input,
		Message:          body.Message,
		Respond:          body.Respond,
		CallID:           r.PathValue("call_id"),
		Approve:          body.Approve,
		Actor:            actorOf(r),
		ExpectedVersion:  body.ExpectedVersion,
		ExpectedArgsHash: body.ExpectedArgsHash,
	})
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, nil)
}

func (s *srv) postResolution(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Action           string `json:"action"`
		Note             string `json:"note,omitempty"`
		RiskAcknowledged bool   `json:"risk_acknowledged,omitempty"`
		RequestID        string `json:"request_id,omitempty"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	rec, err := s.cfg.Engine.ResolveOperation(r.Context(), runtime.Resolution{
		CallID:           r.PathValue("call_id"),
		Action:           body.Action,
		Note:             body.Note,
		Actor:            actorOf(r),
		RiskAcknowledged: body.RiskAcknowledged,
		RequestID:        body.RequestID,
	})
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, rec)
}

func (s *srv) getReconciliations(w http.ResponseWriter, r *http.Request) {
	recs, err := s.cfg.Engine.Reconciliations(r.Context(), r.PathValue("call_id"))
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, recs)
}

// ownMemory: another principal's user memory is invisible to the caller
// (multi-user hosts; "user" = the caller's own).
func ownMemory(r *http.Request, kind string) bool {
	return !memory.IsPrincipalKind(kind) || kind == memory.PrincipalKind(runtime.PrincipalOf(r.Context()))
}

func (s *srv) getMemories(w http.ResponseWriter, r *http.Request) {
	kind := r.URL.Query().Get("kind")
	if kind == memory.KindUser && runtime.PrincipalOf(r.Context()) != "" {
		kind = memory.PrincipalKind(runtime.PrincipalOf(r.Context()))
	}
	entries, err := s.cfg.Engine.Memories(r.Context(), kind)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	out := entries[:0:0]
	for _, en := range entries {
		if ownMemory(r, en.Kind) {
			out = append(out, en)
		}
	}
	s.writeJSON(w, http.StatusOK, out)
}

func (s *srv) deleteMemory(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if all, err := s.cfg.Engine.Memories(r.Context(), ""); err == nil {
		for _, en := range all {
			if en.ID == id && !ownMemory(r, en.Kind) {
				s.writeErr(w, r, schema.Errorf(schema.CodeNotFound, "memory %s", id))
				return
			}
		}
	}
	if err := s.cfg.Engine.DeleteMemory(r.Context(), id); err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, nil)
}

// postMemory adds an entry {kind, content}: hosts manage org rules
// (kind org) agents cannot write themselves.
func (s *srv) postMemory(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Kind    string `json:"kind"`
		Content string `json:"content"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	if body.Kind == memory.KindUser && runtime.PrincipalOf(r.Context()) != "" {
		body.Kind = memory.PrincipalKind(runtime.PrincipalOf(r.Context()))
	}
	if !ownMemory(r, body.Kind) {
		s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput, "memory kind %q is another user's", body.Kind))
		return
	}
	en, err := s.cfg.Engine.AddMemory(r.Context(), memory.Entry{Kind: body.Kind, Content: body.Content, Source: actorOf(r)})
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusCreated, en)
}

// postConsolidate starts background memory consolidation (design 22 F6)
// for {agent, model?} over the sessions finished since the last
// successful consolidation, one run per principal ({runs, run_id = the
// first}; "" agent = the latest run's agent). Nothing new → no runs.
func (s *srv) postConsolidate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Agent string `json:"agent"`
		Model string `json:"model"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	if body.Agent == "" {
		if runs, err := s.cfg.Engine.ListRuns(r.Context(), 50); err == nil {
			for _, run := range runs {
				if run.ParentRunID == "" && run.Definition.Name != "" {
					body.Agent = run.Definition.Name
					break
				}
			}
		}
		if body.Agent == "" {
			s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput, "agent required"))
			return
		}
	}
	refs, err := s.cfg.Engine.ConsolidateMemory(r.Context(), body.Agent, runtime.ConsolidateOptions{Model: body.Model})
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	out := map[string]any{"runs": refs, "agent": body.Agent, "run_id": ""}
	if len(refs) > 0 {
		out["run_id"], out["task_id"] = refs[0].RunID, refs[0].TaskID
	}
	s.writeJSON(w, http.StatusOK, out)
}

func (s *srv) getLive(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (s *srv) getReady(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Engine.Closed() {
		reqID, _ := r.Context().Value(reqIDKey).(string)
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error": map[string]any{
				"code":      schema.CodeCancelled,
				"message":   "engine closed",
				"retryable": false,
			},
			"request_id": reqID,
		})
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

// --- devices ------------------------------------------------------------------

type deviceView struct {
	ID           string              `json:"id"`
	Name         string              `json:"name"`
	Online       bool                `json:"online"`
	LastSeen     *time.Time          `json:"last_seen,omitempty"`
	Generation   int64               `json:"generation"`
	CreatedAt    time.Time           `json:"created_at"`
	Capabilities remote.Capabilities `json:"capabilities"`
}

func (s *srv) postDevice(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	scope, _ := r.Context().Value(scopeKey).(string)
	d, tok, err := s.cfg.Devices.Registry.Create(scope, body.Name, time.Now())
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusCreated, map[string]any{
		"device_id": d.ID, "name": d.Name, "device_token": tok})
}

func (s *srv) listDevices(w http.ResponseWriter, r *http.Request) {
	scope, _ := r.Context().Value(scopeKey).(string)
	out := []deviceView{}
	for _, d := range s.cfg.Devices.Registry.List(scope) {
		online, seen, gen := s.cfg.Devices.Online(d.ID)
		v := deviceView{ID: d.ID, Name: d.Name, Online: online, Generation: gen,
			CreatedAt: d.CreatedAt, Capabilities: d.Caps}
		if !seen.IsZero() {
			v.LastSeen = &seen
		}
		out = append(out, v)
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"devices": out})
}

func (s *srv) deleteDevice(w http.ResponseWriter, r *http.Request) {
	scope, _ := r.Context().Value(scopeKey).(string)
	if err := s.cfg.Devices.Registry.Delete(scope, r.PathValue("id")); err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, nil)
}

// --- triggers -----------------------------------------------------------------

type triggerView struct {
	trigger.Trigger
	NextFire *time.Time `json:"next_fire,omitempty"`
}

func (s *srv) viewTrigger(t trigger.Trigger) triggerView {
	t.TokenHash = ""
	v := triggerView{Trigger: t}
	if n := s.cfg.Triggers.NextFire(t); !n.IsZero() {
		v.NextFire = &n
	}
	return v
}

func (s *srv) postTrigger(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name    string `json:"name"`
		Kind    string `json:"kind"`
		Cron    string `json:"cron"`
		TZ      string `json:"tz"`
		Agent   string `json:"agent"`
		Prompt  string `json:"prompt"`
		Overlap string `json:"overlap"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	scope, _ := r.Context().Value(scopeKey).(string)
	t, tok, err := s.cfg.Triggers.Create(trigger.Trigger{Scope: scope, Name: body.Name, Kind: body.Kind,
		Cron: body.Cron, TZ: body.TZ, Agent: body.Agent, Prompt: body.Prompt, Overlap: body.Overlap})
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	out := map[string]any{"trigger": s.viewTrigger(t)}
	if tok != "" {
		out["hook_url"] = "/v1/hooks/" + t.ID
		out["hook_token"] = tok
	}
	s.writeJSON(w, http.StatusCreated, out)
}

func (s *srv) listTriggers(w http.ResponseWriter, r *http.Request) {
	scope, _ := r.Context().Value(scopeKey).(string)
	out := []triggerView{}
	for _, t := range s.cfg.Triggers.List(scope) {
		out = append(out, s.viewTrigger(t))
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"triggers": out})
}

func (s *srv) deleteTrigger(w http.ResponseWriter, r *http.Request) {
	scope, _ := r.Context().Value(scopeKey).(string)
	if err := s.cfg.Triggers.Delete(scope, r.PathValue("id")); err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, nil)
}

// postHook delivers a webhook: X-Threads3-Hook-Token authenticates;
// Idempotency-Key or X-Delivery-ID deduplicates redeliveries.
func (s *srv) postHook(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/hooks/")
	payload, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput, "payload too large (max 1 MiB)"))
		return
	}
	delivery := r.Header.Get("Idempotency-Key")
	if delivery == "" {
		delivery = r.Header.Get("X-Delivery-ID")
	}
	ref, err := s.cfg.Triggers.Fire(r.Context(), id, r.Header.Get("X-Threads3-Hook-Token"), delivery, payload)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusAccepted, ref)
}

// --- agents & usage -------------------------------------------------------------

func (s *srv) listAgents(w http.ResponseWriter, r *http.Request) {
	scope, _ := r.Context().Value(scopeKey).(string)
	var out []AgentInfo
	if s.cfg.AgentSource != nil {
		out = s.cfg.AgentSource.List(scope)
	} else {
		for name, d := range s.cfg.Agents {
			info := AgentInfo{Name: name, Digest: d.Normalize().Digest()}
			if err := s.cfg.Engine.CheckDefinition(d); err != nil {
				info.Unavailable = err.Error()
			}
			out = append(out, info)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	}
	if out == nil {
		out = []AgentInfo{}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"agents": out})
}

// usageRow aggregates runs for one (agent, model) pair.
type usageRow struct {
	Agent        string         `json:"agent"`
	Model        string         `json:"model"`
	Runs         int            `json:"runs"`
	ByStatus     map[string]int `json:"by_status"`
	InputTokens  int64          `json:"input_tokens"`
	OutputTokens int64          `json:"output_tokens"`
	CacheRead    int64          `json:"cache_read_tokens"`
	CacheWrite   int64          `json:"cache_write_tokens"`
	Reasoning    int64          `json:"reasoning_tokens"`
	UsageUnknown int            `json:"usage_unknown_runs"`
	ActiveTimeMS int64          `json:"active_time_ms"`
}

// getUsage summarizes the scope's recent runs (newest 5000) by agent and
// model, optionally since an RFC 3339 timestamp.
func (s *srv) getUsage(w http.ResponseWriter, r *http.Request) {
	const cap = 5000
	var since time.Time
	if q := r.URL.Query().Get("since"); q != "" {
		t, err := time.Parse(time.RFC3339, q)
		if err != nil {
			s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput, "since must be RFC 3339"))
			return
		}
		since = t
	}
	var step time.Duration
	switch r.URL.Query().Get("bucket") {
	case "":
	case "hour":
		step = time.Hour
	case "day":
		step = 24 * time.Hour
	default:
		s.writeErr(w, r, schema.Errorf(schema.CodeInvalidInput, "bucket must be hour or day"))
		return
	}
	runs, err := s.cfg.Engine.ListRuns(r.Context(), cap)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	var series []usageBucket
	var seriesStart time.Time
	if step > 0 {
		now := time.Now().UTC()
		seriesStart = since.UTC().Truncate(step)
		if since.IsZero() {
			seriesStart = now
			for _, run := range runs {
				if run.CreatedAt.Before(seriesStart) {
					seriesStart = run.CreatedAt.UTC()
				}
			}
			seriesStart = seriesStart.Truncate(step)
		}
		n := int(now.Sub(seriesStart)/step) + 1
		if n > 1000 {
			seriesStart = now.Truncate(step).Add(-999 * step)
			n = 1000
		}
		series = make([]usageBucket, n)
		for i := range series {
			series[i].Start = seriesStart.Add(time.Duration(i) * step)
		}
	}
	rows := map[[2]string]*usageRow{}
	total := usageRow{Agent: "*", Model: "*", ByStatus: map[string]int{}}
	for _, run := range runs {
		if !since.IsZero() && run.CreatedAt.Before(since) {
			continue
		}
		if step > 0 {
			if i := int(run.CreatedAt.UTC().Sub(seriesStart) / step); i >= 0 && i < len(series) {
				b := &series[i]
				b.Runs++
				switch run.Status {
				case "succeeded":
					b.Succeeded++
				case "failed":
					b.Failed++
				case "cancelled":
					b.Cancelled++
				}
				b.InputTokens += run.Usage.InputTokens
				b.OutputTokens += run.Usage.OutputTokens
				b.CacheReadTokens += run.Usage.CacheReadTokens
				b.CacheWriteTokens += run.Usage.CacheWriteTokens
				b.ReasoningTokens += run.Usage.ReasoningTokens
				b.ActiveTimeMS += run.ActiveTime.Milliseconds()
			}
		}
		key := [2]string{run.Definition.Name, run.Definition.Model}
		row := rows[key]
		if row == nil {
			row = &usageRow{Agent: key[0], Model: key[1], ByStatus: map[string]int{}}
			rows[key] = row
		}
		for _, x := range []*usageRow{row, &total} {
			x.Runs++
			x.ByStatus[run.Status]++
			x.InputTokens += run.Usage.InputTokens
			x.OutputTokens += run.Usage.OutputTokens
			x.CacheRead += run.Usage.CacheReadTokens
			x.CacheWrite += run.Usage.CacheWriteTokens
			x.Reasoning += run.Usage.ReasoningTokens
			x.ActiveTimeMS += run.ActiveTime.Milliseconds()
			if !run.Usage.Known {
				x.UsageUnknown++
			}
		}
	}
	out := make([]usageRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, *row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Runs > out[j].Runs })
	resp := map[string]any{"rows": out, "total": total, "truncated": len(runs) == cap}
	if step > 0 {
		resp["series"] = series
	}
	s.writeJSON(w, http.StatusOK, resp)
}

// usageBucket is one point of the usage time series.
type usageBucket struct {
	Start            time.Time `json:"start"`
	Runs             int       `json:"runs"`
	Succeeded        int       `json:"succeeded"`
	Failed           int       `json:"failed"`
	Cancelled        int       `json:"cancelled"`
	InputTokens      int64     `json:"input_tokens"`
	OutputTokens     int64     `json:"output_tokens"`
	CacheReadTokens  int64     `json:"cache_read_tokens"`
	CacheWriteTokens int64     `json:"cache_write_tokens"`
	ReasoningTokens  int64     `json:"reasoning_tokens"`
	ActiveTimeMS     int64     `json:"active_time_ms"`
}

// listModelIO lists the run's raw model exchanges (from its model.io
// events, oldest first); records older than the retention 404 on fetch.
func (s *srv) listModelIO(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	if _, err := s.cfg.Engine.Get(r.Context(), runID); err != nil {
		s.writeErr(w, r, err)
		return
	}
	out := []json.RawMessage{}
	var after int64
	for {
		evs, err := s.cfg.Engine.ReadEvents(r.Context(), runID, after, 500)
		if err != nil {
			s.writeErr(w, r, err)
			return
		}
		for _, ev := range evs {
			if ev.Seq > after {
				after = ev.Seq
			}
			if ev.Type == schema.EventModelIO {
				out = append(out, ev.Data)
			}
		}
		if len(evs) < 500 {
			break
		}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"records": out})
}

// getModelIO returns one raw exchange (request body as sent, streamed
// response as received; credentials are never recorded).
func (s *srv) getModelIO(w http.ResponseWriter, r *http.Request) {
	ex, err := s.cfg.Engine.ModelIO(r.Context(), r.PathValue("id"), r.PathValue("xid"))
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, ex)
}

// postDecisions applies several verdicts atomically ("approve the whole
// turn"): {"decisions":[{call_id, approve, expected_args_hash?, input?}]}.
func (s *srv) postDecisions(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Decisions []struct {
			CallID           string          `json:"call_id"`
			Approve          bool            `json:"approve"`
			ExpectedVersion  int64           `json:"expected_version,omitempty"`
			ExpectedArgsHash string          `json:"expected_args_hash,omitempty"`
			Input            json.RawMessage `json:"input,omitempty"`
			Message          string          `json:"message,omitempty"`
			Respond          bool            `json:"respond,omitempty"`
		} `json:"decisions"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	ds := make([]runtime.Decision, 0, len(body.Decisions))
	for _, d := range body.Decisions {
		ds = append(ds, runtime.Decision{CallID: d.CallID, Approve: d.Approve, Actor: actorOf(r),
			ExpectedVersion: d.ExpectedVersion, ExpectedArgsHash: d.ExpectedArgsHash, Input: d.Input, Message: d.Message, Respond: d.Respond})
	}
	if err := s.cfg.Engine.DecideBatch(r.Context(), ds); err != nil {
		s.writeErr(w, r, err)
		return
	}
	s.writeJSON(w, http.StatusOK, nil)
}
