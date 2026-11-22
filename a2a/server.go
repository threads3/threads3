package a2a

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/threads3/threads3/a2ui"
	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/engine"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/version"
)

// Config configures the A2A server.
type Config struct {
	Engine *engine.Engine
	// Agent is the definition every A2A task runs with. Its policy applies
	// unchanged: tool calls needing approval park the task in
	// TASK_STATE_INPUT_REQUIRED until the owner decides via threads3.
	Agent agent.Definition
	// Card fields; URL is the absolute JSON-RPC endpoint URL.
	Name, Description, Version, URL string
	Skills                          []AgentSkill
	// Push enables push notifications (shared by a host's servers).
	Push *Pusher
	// ExtendedCard, when set, answers GetExtendedAgentCard for
	// authenticated callers (ctx carries the caller's scope/principal):
	// the public card plus what only they may see; false = not configured.
	ExtendedCard func(ctx context.Context, public AgentCard) (AgentCard, bool)
	// A2UI configures the A2UI extension; nil = advertised when the agent
	// offers render_ui, Basic Catalog.
	A2UI *A2UIConfig
}

// A2UIConfig sets how the server speaks the A2UI extension.
type A2UIConfig struct {
	// Tools name the tools whose calls render UI (a2ui.RenderedBy); empty
	// = render_ui. The extension is advertised when the agent offers one.
	Tools []string
	// Enabled advertises the extension even when the agent offers none of
	// Tools (UI from tool results, a2ui.Result).
	Enabled bool
	// Disabled turns the extension off.
	Disabled bool
	// CatalogIDs are the supported catalogs in the card (default: Basic).
	CatalogIDs []string
}

func (c *A2UIConfig) tools() []string {
	if c == nil || len(c.Tools) == 0 {
		return []string{a2ui.ToolName}
	}
	return c.Tools
}

// Server serves the JSON-RPC binding and the agent card.
type Server struct {
	cfg Config
	// ui: runs whose latest message offered an A2UI renderer
	// (a2uiRendererCapabilities for v1.0) — only they get A2UI parts. The
	// offer is also kept on the stored input (metaA2UI), so other
	// instances and restarts answer the same.
	ui sync.Map
}

// metaA2UI is the ProviderMeta key on an A2A input's first block: whether
// the message offered an A2UI renderer.
const metaA2UI = "a2a.a2ui_renderer"

// a2uiAgent reports whether the agent can render UI.
func (s *Server) a2uiAgent() bool {
	c := s.cfg.A2UI
	if c != nil && c.Disabled {
		return false
	}
	if c != nil && c.Enabled {
		return true
	}
	for _, t := range c.tools() {
		if slices.Contains(s.cfg.Agent.Tools, t) {
			return true
		}
	}
	return false
}

// uiOffered reports whether the run's latest A2A input offered a renderer.
func (s *Server) uiOffered(v engine.RunView) bool {
	if on, ok := s.ui.Load(v.Record.ID); ok {
		return on.(bool)
	}
	for i := len(v.Messages) - 1; i >= 0; i-- {
		if m := v.Messages[i].Message; m.Role == schema.RoleUser {
			for _, b := range m.Content {
				if raw, ok := b.ProviderMeta[metaA2UI]; ok {
					return string(raw) == "true"
				}
			}
		}
	}
	return false
}

// rendererOffers reports whether a message offers an A2UI v1.0 renderer
// (message metadata first, then each DataPart's, as the extension reads).
func rendererOffers(m Message) bool {
	has := func(meta map[string]any) bool {
		caps, _ := meta["a2uiRendererCapabilities"].(map[string]any)
		_, ok := caps[a2ui.Version]
		return ok
	}
	if has(m.Metadata) {
		return true
	}
	for _, p := range m.Parts {
		if len(p.Data) > 0 && has(p.Metadata) {
			return true
		}
	}
	return false
}

// New returns a Server.
func New(cfg Config) *Server {
	if cfg.Version == "" {
		cfg.Version = version.Version
	}
	if cfg.Name == "" {
		cfg.Name = "threads3 agent"
	}
	return &Server{cfg: cfg}
}

func (s *Server) capabilities() AgentCapabilities {
	c := AgentCapabilities{Streaming: true, PushNotifications: s.cfg.Push != nil, ExtendedAgentCard: s.cfg.ExtendedCard != nil}
	if s.a2uiAgent() {
		cats := []string{a2ui.BasicCatalogID}
		if s.cfg.A2UI != nil && len(s.cfg.A2UI.CatalogIDs) > 0 {
			cats = s.cfg.A2UI.CatalogIDs
		}
		c.Extensions = append(c.Extensions, AgentExtension{URI: a2ui.ExtensionURI, Description: "Renders interactive UI with A2UI v1.0",
			Params: map[string]any{"supportedCatalogIds": cats}})
	}
	return c
}

// Card returns the public agent card.
func (s *Server) Card() AgentCard {
	skills := s.cfg.Skills
	if skills == nil {
		skills = []AgentSkill{{ID: "general", Name: s.cfg.Name, Description: s.cfg.Description, Tags: []string{"general"}}}
	}
	return AgentCard{
		Name: s.cfg.Name, Description: s.cfg.Description, Version: s.cfg.Version,
		SupportedInterfaces: []AgentInterface{{URL: s.cfg.URL, ProtocolBinding: "JSONRPC", ProtocolVersion: ProtocolVersion}},
		Capabilities:        s.capabilities(),
		SecuritySchemes: map[string]map[string]any{
			"bearer": {"httpAuthSecurityScheme": map[string]any{"scheme": "Bearer"}}},
		SecurityRequirements: []map[string]any{{"schemes": map[string]any{"bearer": map[string]any{"list": []string{}}}}},
		DefaultInputModes:    []string{"text/plain", "application/json", "image/png", "image/jpeg", "image/gif", "image/webp", "application/pdf"},
		DefaultOutputModes:   []string{"text/plain"},
		Skills:               skills,
	}
}

// CardHandler serves GET /.well-known/agent-card.json (unauthenticated).
func (s *Server) CardHandler(w http.ResponseWriter, r *http.Request) {
	b, _ := json.Marshal(s.Card())
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "max-age=300")
	w.Header().Set("ETag", fmt.Sprintf(`"%s"`, s.cfg.Version))
	w.Write(b)
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

func rpcErr(code int, format string, a ...any) *RPCError {
	return &RPCError{Code: code, Message: fmt.Sprintf(format, a...)}
}

// ServeHTTP handles the JSON-RPC endpoint. The caller (threads3 server)
// has already authenticated the request and put its scope in ctx.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req rpcRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20)).Decode(&req); err != nil {
		writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: rpcErr(CodeParseError, "Invalid JSON payload")})
		return
	}
	if req.ID == nil {
		req.ID = json.RawMessage("null")
	}
	fail := func(e *RPCError) { writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: e}) }
	if req.JSONRPC != "2.0" || req.Method == "" {
		fail(rpcErr(CodeInvalidRequest, "Request payload validation error"))
		return
	}
	v := r.Header.Get("A2A-Version")
	if v == "" {
		v = r.URL.Query().Get("A2A-Version")
	}
	if v == "" {
		v = "0.3" // spec §3.6.2: empty means 0.3
	}
	if v != ProtocolVersion {
		fail(rpcErr(CodeVersionNotSupported, "A2A version %s not supported; this agent serves %s", v, ProtocolVersion))
		return
	}
	ctx := r.Context()
	switch req.Method {
	case "SendMessage":
		var p SendMessageRequest
		if e := decode(req.Params, &p); e != nil {
			fail(e)
			return
		}
		t, e := s.sendMessage(ctx, p)
		if e != nil {
			fail(e)
			return
		}
		writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"task": t}})
	case "SendStreamingMessage":
		var p SendMessageRequest
		if e := decode(req.Params, &p); e != nil {
			fail(e)
			return
		}
		p.Configuration = ensureCfg(p.Configuration)
		p.Configuration.ReturnImmediately = true
		t, e := s.sendMessage(ctx, p)
		if e != nil {
			fail(e)
			return
		}
		s.stream(w, r, req.ID, t.ID)
	case "GetTask":
		var p struct {
			ID            string `json:"id"`
			HistoryLength *int   `json:"historyLength"`
		}
		if e := decode(req.Params, &p); e != nil {
			fail(e)
			return
		}
		t, e := s.task(ctx, p.ID, p.HistoryLength)
		if e != nil {
			fail(e)
			return
		}
		writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: t})
	case "ListTasks":
		res, e := s.listTasks(ctx, req.Params)
		if e != nil {
			fail(e)
			return
		}
		writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: res})
	case "CancelTask":
		var p struct {
			ID string `json:"id"`
		}
		if e := decode(req.Params, &p); e != nil {
			fail(e)
			return
		}
		t, e := s.cancel(ctx, p.ID)
		if e != nil {
			fail(e)
			return
		}
		writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: t})
	case "SubscribeToTask":
		var p struct {
			ID string `json:"id"`
		}
		if e := decode(req.Params, &p); e != nil {
			fail(e)
			return
		}
		t, e := s.task(ctx, p.ID, intp(0))
		if e != nil {
			fail(e)
			return
		}
		if Terminal(t.Status.State) {
			fail(rpcErr(CodeUnsupportedOperation, "task %s is in terminal state %s", p.ID, t.Status.State))
			return
		}
		s.stream(w, r, req.ID, p.ID)
	case "CreateTaskPushNotificationConfig", "GetTaskPushNotificationConfig",
		"ListTaskPushNotificationConfigs", "DeleteTaskPushNotificationConfig":
		res, e := s.push(ctx, req.Method, req.Params)
		if e != nil {
			fail(e)
			return
		}
		writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: res})
	case "GetExtendedAgentCard":
		if s.cfg.ExtendedCard == nil {
			fail(rpcErr(CodeUnsupportedOperation, "this agent has no extended agent card"))
			return
		}
		card, ok := s.cfg.ExtendedCard(ctx, s.Card())
		if !ok {
			fail(rpcErr(CodeExtendedCardNotConfig, "no extended agent card is configured"))
			return
		}
		writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: card})
	default:
		fail(rpcErr(CodeMethodNotFound, "Method not found"))
	}
}

func ensureCfg(c *SendMessageConfiguration) *SendMessageConfiguration {
	if c == nil {
		return &SendMessageConfiguration{}
	}
	return c
}

func intp(n int) *int { return &n }

func decode(raw json.RawMessage, v any) *RPCError {
	if len(raw) == 0 {
		return rpcErr(CodeInvalidParams, "Invalid parameters: params required")
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return rpcErr(CodeInvalidParams, "Invalid parameters: %v", err)
	}
	return nil
}

func writeRPC(w http.ResponseWriter, resp rpcResponse) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// mapErr translates engine errors.
func mapErr(err error, taskID string) *RPCError {
	switch schema.CodeOf(err) {
	case schema.CodeNotFound:
		return rpcErr(CodeTaskNotFound, "task %s not found", taskID)
	case schema.CodeInvalidInput:
		return rpcErr(CodeInvalidParams, "Invalid parameters: %v", err)
	}
	return rpcErr(CodeInternal, "Internal error: %v", err)
}

// Inbound file limits.
const (
	maxImageBytes = 5 << 20
	maxTextFile   = 256 << 10
	maxPDFBytes   = 10 << 20
)

var imageTypes = map[string]bool{"image/png": true, "image/jpeg": true, "image/gif": true, "image/webp": true}

// textual reports media types whose raw bytes are passed on as text.
func textual(mt string) bool {
	mt = strings.ToLower(strings.TrimSpace(strings.SplitN(mt, ";", 2)[0]))
	switch {
	case strings.HasPrefix(mt, "text/"):
		return true
	case mt == "application/json", mt == "application/xml", mt == "application/yaml", mt == "application/x-yaml", mt == "application/csv":
		return true
	}
	return false
}

// partsToBlocks converts inbound parts: text and data as text; raw files
// as image blocks (png/jpeg/gif/webp ≤5 MiB, checked by content) or, for
// textual types (≤256 KiB UTF-8), as a <file> text block; url parts as a
// reference the agent may fetch with its own (guarded) tools. Other files
// are refused with ContentTypeNotSupported.
func partsToBlocks(parts []Part, meta map[string]any) ([]schema.Block, *RPCError) {
	var out []schema.Block
	for i, p := range parts {
		if mt, _ := p.Metadata["mimeType"].(string); mt == a2ui.MIMEType && len(p.Data) > 0 {
			blocks, e := a2uiEvents(i, p.Data, meta)
			if e != nil {
				return nil, e
			}
			out = append(out, blocks...)
			continue
		}
		name := p.Filename
		if name == "" {
			name = fmt.Sprintf("file-%d", i+1)
		}
		switch {
		case p.Text != nil:
			out = append(out, schema.Block{Type: schema.BlockText, Text: *p.Text})
		case len(p.Data) > 0:
			out = append(out, schema.Block{Type: schema.BlockText, Text: "```json\n" + string(p.Data) + "\n```"})
		case len(p.Raw) > 0:
			mt := http.DetectContentType(p.Raw)
			switch {
			case imageTypes[mt]:
				if len(p.Raw) > maxImageBytes {
					return nil, rpcErr(CodeInvalidParams, "Invalid parameters: part %d: images are limited to 5 MiB", i)
				}
				out = append(out, schema.Block{Type: schema.BlockImage, MediaType: mt, Data: p.Raw})
			case mt == "application/pdf":
				if len(p.Raw) > maxPDFBytes {
					return nil, rpcErr(CodeInvalidParams, "Invalid parameters: part %d: PDFs are limited to 10 MiB", i)
				}
				// models without native PDF input get a note from the adapter
				out = append(out, schema.Block{Type: schema.BlockDocument, MediaType: mt, Data: p.Raw, Name: name})
			case textual(p.MediaType) || (p.MediaType == "" && strings.HasPrefix(mt, "text/plain")):
				if len(p.Raw) > maxTextFile || !utf8.Valid(p.Raw) {
					return nil, rpcErr(CodeInvalidParams, "Invalid parameters: part %d: text files must be UTF-8 and at most 256 KiB", i)
				}
				out = append(out, schema.Block{Type: schema.BlockText, Text: fmt.Sprintf("<file name=%q type=%q>\n%s\n</file>", name, p.MediaType, p.Raw)})
			default:
				return nil, rpcErr(CodeContentTypeNotSupport, "part %d: file type %s is not supported (images png/jpeg/gif/webp, PDF and text files are)", i, firstNonEmpty(p.MediaType, mt))
			}
		case p.URL != nil:
			if e := validWebhook(*p.URL); e != nil {
				return nil, rpcErr(CodeInvalidParams, "Invalid parameters: part %d: url must be an absolute http(s) URL", i)
			}
			out = append(out, schema.Block{Type: schema.BlockText, Text: fmt.Sprintf("[file %q (%s) at %s — not downloaded; fetch it only if needed and you have a web tool]", name, firstNonEmpty(p.MediaType, "unknown type"), *p.URL)})
		default:
			return nil, rpcErr(CodeInvalidParams, "Invalid parameters: part %d has no content", i)
		}
	}
	if len(out) == 0 {
		return nil, rpcErr(CodeInvalidParams, "Invalid parameters: message has no parts")
	}
	return out, nil
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// push serves the four push-notification-config methods.
func (s *Server) push(ctx context.Context, method string, raw json.RawMessage) (any, *RPCError) {
	if s.cfg.Push == nil {
		return nil, rpcErr(CodePushNotSupported, "push notifications are not supported")
	}
	var p struct {
		TaskPushNotificationConfig
		PageSize  int    `json:"pageSize"`
		PageToken string `json:"pageToken"`
	}
	if e := decode(raw, &p); e != nil {
		return nil, e
	}
	if _, e := s.task(ctx, p.TaskID, intp(0)); e != nil {
		return nil, e
	}
	scope := engine.ScopeOf(ctx)
	switch method {
	case "CreateTaskPushNotificationConfig":
		return s.cfg.Push.create(scope, p.TaskPushNotificationConfig)
	case "ListTaskPushNotificationConfigs":
		return map[string]any{"configs": s.cfg.Push.list(scope, p.TaskID), "nextPageToken": ""}, nil
	case "GetTaskPushNotificationConfig":
		for _, c := range s.cfg.Push.list(scope, p.TaskID) {
			if c.ID == p.ID {
				return c, nil
			}
		}
		return nil, rpcErr(CodeTaskNotFound, "push notification config %s not found", p.ID)
	}
	if p.ID == "" {
		return nil, rpcErr(CodeInvalidParams, "Invalid parameters: id required")
	}
	s.cfg.Push.remove(scope, p.TaskID, p.ID)
	return map[string]any{}, nil
}

// sendMessage starts or continues work and returns the resulting task
// (blocking until terminal/interrupted unless returnImmediately).
func (s *Server) sendMessage(ctx context.Context, p SendMessageRequest) (*Task, *RPCError) {
	m := p.Message
	if m.MessageID == "" {
		return nil, rpcErr(CodeInvalidParams, "Invalid parameters: message.messageId required")
	}
	if m.Role != RoleUser {
		return nil, rpcErr(CodeInvalidParams, "Invalid parameters: message.role must be %s", RoleUser)
	}
	content, e := partsToBlocks(m.Parts, m.Metadata)
	if e != nil {
		return nil, e
	}
	offers := rendererOffers(m)
	if len(content) > 0 && s.a2uiAgent() {
		meta := map[string]json.RawMessage{}
		for k, v := range content[0].ProviderMeta {
			meta[k] = v
		}
		meta[metaA2UI] = json.RawMessage(strconv.FormatBool(offers))
		content[0].ProviderMeta = meta
	}
	if pc := ensureCfg(p.Configuration).TaskPushNotificationConfig; pc != nil {
		// checked before any work starts
		if s.cfg.Push == nil {
			return nil, rpcErr(CodePushNotSupported, "push notifications are not supported")
		}
		if e := validWebhook(pc.URL); e != nil {
			return nil, e
		}
	}
	// messageId deduplicates retries of the same send.
	reqID := "a2a:" + m.MessageID
	e2 := s.cfg.Engine
	var runID string
	switch {
	case m.TaskID != "":
		v, err := e2.Get(ctx, m.TaskID)
		if err != nil {
			return nil, mapErr(err, m.TaskID)
		}
		if m.ContextID != "" && m.ContextID != v.Record.TaskID {
			return nil, rpcErr(CodeInvalidParams, "Invalid parameters: contextId does not match task %s", m.TaskID)
		}
		if store.TerminalRun(v.Record.Status) {
			return nil, rpcErr(CodeUnsupportedOperation, "task %s is terminal; send a new message with its contextId to continue the conversation", m.TaskID)
		}
		if err := e2.Steer(ctx, engine.SteerInput{InputID: reqID, RunID: m.TaskID, Content: content}); err != nil {
			return nil, mapErr(err, m.TaskID)
		}
		runID = m.TaskID
	case m.ContextID != "":
		prev, ok, err := e2.LatestRunOfTask(ctx, m.ContextID)
		if err != nil {
			return nil, mapErr(err, "")
		}
		if !ok {
			// Only server-generated contexts are accepted (spec §3.4.1).
			return nil, rpcErr(CodeInvalidParams, "Invalid parameters: unknown contextId %q", m.ContextID)
		}
		if !store.TerminalRun(prev.Status) {
			return nil, rpcErr(CodeUnsupportedOperation, "context %s has an active task %s; send to that taskId instead", m.ContextID, prev.ID)
		}
		def := s.cfg.Agent
		ref, err := e2.Enqueue(ctx, engine.EnqueueInput{InputID: reqID, TaskID: m.ContextID, Definition: &def, Content: content})
		if err != nil {
			return nil, mapErr(err, "")
		}
		if ref.RunID == "" {
			return nil, rpcErr(CodeUnsupportedOperation, "context %s is busy; retry shortly", m.ContextID)
		}
		runID = ref.RunID
	default:
		ref, err := e2.Submit(ctx, engine.SubmitRequest{RequestID: reqID, Definition: s.cfg.Agent, Input: content})
		if err != nil {
			return nil, mapErr(err, "")
		}
		runID = ref.RunID
	}
	s.ui.Store(runID, offers)
	cfg := ensureCfg(p.Configuration)
	if pc := cfg.TaskPushNotificationConfig; pc != nil {
		c := *pc
		c.TaskID = runID
		if _, e := s.cfg.Push.create(engine.ScopeOf(ctx), c); e != nil {
			return nil, e
		}
	}
	if !cfg.ReturnImmediately {
		if _, err := e2.Wait(ctx, runID); err != nil && ctx.Err() == nil {
			return nil, mapErr(err, runID)
		}
	}
	return s.task(ctx, runID, cfg.HistoryLength)
}

// stateOf maps a run to an A2A task state: waiting for its own background
// sub-agents is still work, not input required.
func stateOf(r store.RunRecord) string {
	if r.Status == store.RunWaiting && r.WaitReason == store.WaitSubagents {
		return StateWorking
	}
	switch r.Status {
	case store.RunQueued:
		return StateSubmitted
	case store.RunRunning:
		return StateWorking
	case store.RunWaiting:
		return StateInputRequired
	case store.RunSucceeded:
		return StateCompleted
	case store.RunCancelled:
		return StateCanceled
	}
	return StateFailed
}

func agentMsg(v engine.RunView, text string) *Message {
	return &Message{MessageID: "status-" + v.Record.ID + "-" + strconv.FormatInt(v.Record.Version, 10),
		ContextID: v.Record.TaskID, TaskID: v.Record.ID, Role: RoleAgent, Parts: []Part{TextPart(text)}}
}

// toTask renders a run view as an A2A task.
func toTask(v engine.RunView, historyLength *int) *Task {
	r := v.Record
	t := &Task{ID: r.ID, ContextID: r.TaskID,
		Status: TaskStatus{State: stateOf(r), Timestamp: r.UpdatedAt.UTC().Format(time.RFC3339)}}
	switch {
	case r.Status == store.RunWaiting && r.WaitReason != store.WaitSubagents:
		why := "waiting: " + r.WaitReason
		if r.WaitReason == store.WaitApproval {
			why = "waiting for the agent owner to approve a pending tool call"
		}
		t.Status.Message = agentMsg(v, why)
	case r.Error != nil:
		t.Status.Message = agentMsg(v, string(r.Error.Code)+": "+r.Error.Message)
	}
	if r.Result != "" {
		t.Artifacts = []Artifact{{ArtifactID: "result", Name: "result", Parts: []Part{TextPart(r.Result)}}}
	}
	var hist []Message
	for _, mr := range v.Messages {
		var b strings.Builder
		for _, blk := range mr.Message.Content {
			// only the user's and the agent's own text: engine-injected context
			// (instructions, memories, knowledge) is not conversation
			if blk.Type == schema.BlockText && !blk.IsInjectedContext() {
				b.WriteString(blk.Text)
			}
		}
		if strings.TrimSpace(b.String()) == "" {
			continue
		}
		role := RoleUser
		if mr.Message.Role == schema.RoleAssistant {
			role = RoleAgent
		}
		hist = append(hist, Message{MessageID: fmt.Sprintf("%s-m%d", r.ID, mr.Seq),
			ContextID: r.TaskID, TaskID: r.ID, Role: role, Parts: []Part{TextPart(b.String())}})
	}
	if historyLength != nil {
		if *historyLength <= 0 {
			hist = nil
		} else if len(hist) > *historyLength {
			hist = hist[len(hist)-*historyLength:]
		}
	}
	t.History = hist
	return t
}

func (s *Server) task(ctx context.Context, id string, historyLength *int) (*Task, *RPCError) {
	if id == "" {
		return nil, rpcErr(CodeInvalidParams, "Invalid parameters: id required")
	}
	v, err := s.cfg.Engine.Get(ctx, id)
	if err != nil {
		return nil, mapErr(err, id)
	}
	if v.Record.ParentRunID != "" {
		// Sub-agent runs are internal, not A2A tasks.
		return nil, rpcErr(CodeTaskNotFound, "task %s not found", id)
	}
	return s.toTask(v, historyLength), nil
}

// toTask adds the A2UI artifact for renderers that offered A2UI: the
// messages the run's render_ui calls sent, as one DataPart.
func (s *Server) toTask(v engine.RunView, historyLength *int) *Task {
	t := toTask(v, historyLength)
	if !s.a2uiAgent() || !s.uiOffered(v) {
		return t
	}
	msgs := make([]schema.Message, len(v.Messages))
	for i, mr := range v.Messages {
		msgs[i] = mr.Message
	}
	if ui := a2ui.RenderedBy(msgs, s.cfg.A2UI.tools()...); len(ui) > 0 {
		data, _ := json.Marshal(ui)
		t.Artifacts = append(t.Artifacts, Artifact{ArtifactID: "a2ui", Name: "ui",
			Parts: []Part{{Data: data, Metadata: map[string]any{"mimeType": a2ui.MIMEType}}}})
	}
	return t
}

// a2uiEvents turns a renderer's A2UI DataPart (a list of renderer-to-agent
// messages) into user text: actions in the shared action format (with the
// surface's data model from a2uiRendererDataModel), errors as a note.
func a2uiEvents(i int, data json.RawMessage, meta map[string]any) ([]schema.Block, *RPCError) {
	var list []json.RawMessage
	if json.Unmarshal(data, &list) != nil {
		return nil, rpcErr(CodeInvalidParams, "Invalid parameters: part %d: A2UI data must be a list of messages", i)
	}
	models, _ := meta["a2uiRendererDataModel"].(map[string]any)
	surfaces, _ := models["surfaces"].(map[string]any)
	var out []schema.Block
	for j, raw := range list {
		if err := a2ui.ValidateEvent(raw); err != nil {
			return nil, rpcErr(CodeInvalidParams, "Invalid parameters: part %d: A2UI message %d: %v", i, j, err)
		}
		var ev struct {
			Action *a2ui.Action    `json:"action"`
			Error  json.RawMessage `json:"error"`
		}
		_ = json.Unmarshal(raw, &ev)
		switch {
		case ev.Action != nil:
			var dm json.RawMessage
			if m, ok := surfaces[ev.Action.SurfaceID]; ok {
				dm, _ = json.Marshal(m)
			}
			out = append(out, schema.Block{Type: schema.BlockText, Text: a2ui.ActionText(*ev.Action, dm)})
		case len(ev.Error) > 0:
			out = append(out, schema.Block{Type: schema.BlockText, Text: "[UI error] the renderer reported: " + string(ev.Error)})
		}
	}
	return out, nil
}

func (s *Server) cancel(ctx context.Context, id string) (*Task, *RPCError) {
	t, e := s.task(ctx, id, intp(0))
	if e != nil {
		return nil, e
	}
	if t.Status.State == StateCanceled {
		return t, nil // idempotent
	}
	if Terminal(t.Status.State) {
		return nil, rpcErr(CodeTaskNotCancelable, "task %s is %s and cannot be canceled", id, t.Status.State)
	}
	if err := s.cfg.Engine.Cancel(ctx, id); err != nil {
		return nil, mapErr(err, id)
	}
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s.cfg.Engine.WaitTerminal(wctx, id)
	return s.task(ctx, id, intp(0))
}

// listTasks pages over the scope's most recent top-level runs. The page
// token encodes the last returned (updated_at, id) pair (cursor).
func (s *Server) listTasks(ctx context.Context, raw json.RawMessage) (any, *RPCError) {
	var p struct {
		ContextID        string `json:"contextId"`
		Status           string `json:"status"`
		PageSize         int    `json:"pageSize"`
		PageToken        string `json:"pageToken"`
		HistoryLength    *int   `json:"historyLength"`
		IncludeArtifacts bool   `json:"includeArtifacts"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, rpcErr(CodeInvalidParams, "Invalid parameters: %v", err)
		}
	}
	if p.PageSize == 0 {
		p.PageSize = 50
	}
	if p.PageSize < 1 || p.PageSize > 100 {
		return nil, rpcErr(CodeInvalidParams, "Invalid parameters: pageSize must be 1-100")
	}
	var after struct {
		T  time.Time `json:"t"`
		ID string    `json:"id"`
	}
	if p.PageToken != "" {
		b, err := base64.RawURLEncoding.DecodeString(p.PageToken)
		if err != nil || json.Unmarshal(b, &after) != nil {
			return nil, rpcErr(CodeInvalidParams, "Invalid parameters: bad pageToken")
		}
	}
	runs, err := s.cfg.Engine.ListRuns(ctx, 1000)
	if err != nil {
		return nil, mapErr(err, "")
	}
	sort.SliceStable(runs, func(i, j int) bool {
		if !runs[i].UpdatedAt.Equal(runs[j].UpdatedAt) {
			return runs[i].UpdatedAt.After(runs[j].UpdatedAt)
		}
		return runs[i].ID > runs[j].ID
	})
	var matched []store.RunRecord
	for _, r := range runs {
		if r.ParentRunID != "" || (p.ContextID != "" && r.TaskID != p.ContextID) ||
			(p.Status != "" && stateOf(r) != p.Status) {
			continue
		}
		matched = append(matched, r)
	}
	start := 0
	if p.PageToken != "" {
		start = len(matched)
		for i, r := range matched {
			if r.UpdatedAt.Before(after.T) || (r.UpdatedAt.Equal(after.T) && r.ID < after.ID) {
				start = i
				break
			}
		}
	}
	end := min(start+p.PageSize, len(matched))
	tasks := []*Task{}
	for _, r := range matched[start:end] {
		v, err := s.cfg.Engine.Get(ctx, r.ID)
		if err != nil {
			continue
		}
		t := s.toTask(v, p.HistoryLength)
		if !p.IncludeArtifacts {
			t.Artifacts = nil
		}
		tasks = append(tasks, t)
	}
	next := ""
	if end < len(matched) {
		last := matched[end-1]
		b, _ := json.Marshal(map[string]any{"t": last.UpdatedAt, "id": last.ID})
		next = base64.RawURLEncoding.EncodeToString(b)
	}
	return map[string]any{"tasks": tasks, "nextPageToken": next, "pageSize": p.PageSize, "totalSize": len(matched)}, nil
}

// stream writes the task-lifecycle SSE stream: the Task first, then a
// statusUpdate on every state change, the result artifact, and closes
// at a terminal state (or an interrupted one, after reporting it).
func (s *Server) stream(w http.ResponseWriter, r *http.Request, id json.RawMessage, runID string) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	send := func(sr StreamResponse) {
		b, _ := json.Marshal(rpcResponse{JSONRPC: "2.0", ID: id, Result: sr})
		fmt.Fprintf(w, "data: %s\n\n", b)
		fl.Flush()
	}
	ctx := r.Context()
	eng := s.cfg.Engine
	t, e := s.task(ctx, runID, intp(0))
	if e != nil {
		send(StreamResponse{Message: &Message{MessageID: "err", Role: RoleAgent, Parts: []Part{TextPart(e.Message)}}})
		return
	}
	send(StreamResponse{Task: t})
	last := t.Status.State
	finish := func(t *Task) bool {
		if Terminal(t.Status.State) || t.Status.State == StateInputRequired {
			if t.Status.State == StateCompleted && len(t.Artifacts) > 0 {
				send(StreamResponse{ArtifactUpdate: &TaskArtifactUpdateEvent{TaskID: t.ID, ContextID: t.ContextID,
					Artifact: t.Artifacts[0], LastChunk: true}})
			}
			return true
		}
		return false
	}
	if finish(t) {
		return
	}
	ch, err := eng.Watch(ctx, runID, 0)
	if err != nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if ev.Type != schema.EventRunStateChanged && ev.Type != schema.EventRunFinished {
				continue
			}
			t, e := s.task(ctx, runID, intp(0))
			if e != nil {
				return
			}
			if t.Status.State != last {
				last = t.Status.State
				send(StreamResponse{StatusUpdate: &TaskStatusUpdateEvent{TaskID: t.ID, ContextID: t.ContextID, Status: t.Status}})
			}
			if finish(t) {
				return
			}
		}
	}
}
