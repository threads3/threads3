package serve

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/version"
)

type acpWire struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type acpSession struct {
	mu        sync.Mutex
	cancel    context.CancelFunc
	cancelled bool
}

type acpConn struct {
	s         *Server
	agentName string
	writeMu   sync.Mutex
	write     func(acpWire) error

	nextRequest atomic.Int64
	pendingMu   sync.Mutex
	pending     map[string]chan acpWire

	sessionsMu sync.Mutex
	sessions   map[string]*acpSession
}

func (c *acpConn) send(v acpWire) error {
	v.JSONRPC = "2.0"
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.write(v)
}

func (c *acpConn) respond(id json.RawMessage, result any, err error) error {
	resp := acpWire{ID: id, Result: json.RawMessage(nil)}
	if err != nil {
		resp.Error = rpcErr(err)
		resp.Result = nil
	} else {
		raw, merr := json.Marshal(result)
		if merr != nil {
			return merr
		}
		resp.Result = raw
	}
	return c.send(resp)
}

func (c *acpConn) notify(session, update any) error {
	return c.send(acpWire{Method: "session/update", Params: mustJSON(map[string]any{"sessionId": session, "update": update})})
}

func mustJSON(v any) json.RawMessage {
	raw, _ := json.Marshal(v)
	return raw
}

func (c *acpConn) request(ctx context.Context, method string, params any) (acpWire, error) {
	n := c.nextRequest.Add(1)
	idRaw, _ := json.Marshal(n)
	ch := make(chan acpWire, 1)
	c.pendingMu.Lock()
	c.pending[string(idRaw)] = ch
	c.pendingMu.Unlock()
	defer func() {
		c.pendingMu.Lock()
		delete(c.pending, string(idRaw))
		c.pendingMu.Unlock()
	}()
	if err := c.send(acpWire{ID: idRaw, Method: method, Params: mustJSON(params)}); err != nil {
		return acpWire{}, err
	}
	select {
	case <-ctx.Done():
		return acpWire{}, ctx.Err()
	case resp := <-ch:
		if resp.Error != nil {
			return resp, errors.New(resp.Error.Message)
		}
		return resp, nil
	}
}

func acpDecode[T any](raw json.RawMessage, v *T) error {
	if len(raw) == 0 {
		return errBadRequest("params are required")
	}
	return json.Unmarshal(raw, v)
}

type acpContent struct {
	Type     string          `json:"type"`
	Text     string          `json:"text,omitempty"`
	Name     string          `json:"name,omitempty"`
	URI      string          `json:"uri,omitempty"`
	MimeType string          `json:"mimeType,omitempty"`
	Resource json.RawMessage `json:"resource,omitempty"`
	Data     string          `json:"data,omitempty"`
}

func acpPromptBlocks(prompt []acpContent) ([]schema.Block, error) {
	if len(prompt) == 0 {
		return nil, errBadRequest("prompt must not be empty")
	}
	var blocks []schema.Block
	var text strings.Builder
	flush := func() {
		if text.Len() != 0 {
			blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: text.String()})
			text.Reset()
		}
	}
	for _, b := range prompt {
		switch b.Type {
		case "text":
			if b.Text == "" {
				return nil, errBadRequest("text content must not be empty")
			}
			flush()
			blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: b.Text})
		case "resource_link":
			if b.URI == "" {
				return nil, errBadRequest("resource_link uri is required")
			}
			name := b.Name
			if name == "" {
				name = b.URI
			}
			if text.Len() != 0 && !strings.HasSuffix(text.String(), "\n") {
				text.WriteByte('\n')
			}
			text.WriteString("Resource ")
			text.WriteString(name)
			text.WriteString(": ")
			text.WriteString(b.URI)
			text.WriteByte('\n')
		case "resource", "image", "audio":
			return nil, errBadRequest("content type " + b.Type + " is not supported by this agent")
		default:
			return nil, errBadRequest("unknown content type " + b.Type)
		}
	}
	flush()
	if len(blocks) == 0 {
		return nil, errBadRequest("prompt must contain content")
	}
	return blocks, nil
}

func acpTextUpdate(kind, messageID, text string) map[string]any {
	return map[string]any{"sessionUpdate": kind, "messageId": messageID, "content": map[string]any{"type": "text", "text": text}}
}

type acpRunState struct {
	message  int
	chunk    bool
	suppress bool
}

func (c *acpConn) emitEvent(session string, st *acpRunState, ev agent.Event) error {
	if ev.Task != "" {
		return nil
	}
	switch ev.Kind {
	case agent.EventTextDelta:
		if st.suppress {
			return nil
		}
		if ev.Delta == "" {
			return nil
		}
		if !st.chunk {
			st.message++
			st.chunk = true
		}
		return c.notify(session, acpTextUpdate("agent_message_chunk", "acp-message-"+strconv.Itoa(st.message), ev.Delta))
	case agent.EventThinkingDelta:
		if st.suppress {
			return nil
		}
		if ev.Delta == "" {
			return nil
		}
		if !st.chunk {
			st.message++
			st.chunk = true
		}
		return c.notify(session, acpTextUpdate("agent_thought_chunk", "acp-message-"+strconv.Itoa(st.message), ev.Delta))
	case agent.EventMessage:
		if ev.Message != nil && ev.Message.Role == schema.RoleAssistant && !st.chunk {
			if text := schemaTranscriptText(*ev.Message); text != "" {
				st.message++
				st.suppress = true
				if err := c.notify(session, acpTextUpdate("agent_message_chunk", "acp-message-"+strconv.Itoa(st.message), text)); err != nil {
					return err
				}
			}
		}
		st.chunk = false
	case agent.EventToolStart:
		if ev.Tool == nil {
			return nil
		}
		var input any
		_ = json.Unmarshal(ev.Tool.Input, &input)
		return c.notify(session, map[string]any{
			"sessionUpdate": "tool_call", "toolCallId": ev.Tool.ID, "title": ev.Tool.Name, "name": ev.Tool.Name,
			"status": "in_progress", "rawInput": input,
		})
	case agent.EventToolResult:
		st.suppress = false
		if ev.Tool == nil {
			return nil
		}
		status := "completed"
		if ev.Tool.IsError {
			status = "failed"
		}
		return c.notify(session, map[string]any{
			"sessionUpdate": "tool_call_update", "toolCallId": ev.Tool.ID, "status": status, "rawOutput": ev.Tool.Output,
		})
	}
	return nil
}

func (c *acpConn) drainStream(session string, st *acpRunState, seq func(func(agent.Event, error) bool)) (*agent.Result, error) {
	var result *agent.Result
	for ev, err := range seq {
		if ev.Kind == agent.EventResult {
			result = ev.Result
		}
		if err != nil {
			return result, err
		}
		if err := c.emitEvent(session, st, ev); err != nil {
			return result, err
		}
	}
	return result, nil
}

type acpApproval struct {
	key    string
	prompt agent.ApprovalPrompt
}

func flattenPending(in []durable.Pending) []durable.Pending {
	out := append([]durable.Pending(nil), in...)
	for i := 0; i < len(out); i++ {
		out = append(out, out[i].Children...)
	}
	return out
}

func approvalPendings(pending []durable.Pending) []acpApproval {
	var out []acpApproval
	for _, p := range flattenPending(pending) {
		if !strings.HasPrefix(p.Key, "agent/approval/") || len(p.Prompt) == 0 {
			continue
		}
		var prompt agent.ApprovalPrompt
		if json.Unmarshal(p.Prompt, &prompt) == nil {
			out = append(out, acpApproval{key: p.Key, prompt: prompt})
		}
	}
	return out
}

func (c *acpConn) resolveApprovals(ctx context.Context, session string, st *acpRunState, a Agent, result *agent.Result) (*agent.Result, error) {
	for result != nil && result.Status == agent.StatusPaused {
		approvals := approvalPendings(result.Pending)
		if len(approvals) == 0 {
			return result, errBadRequest("session is waiting for unsupported external input")
		}
		answers := map[string]any{}
		for _, ap := range approvals {
			var input any
			_ = json.Unmarshal(ap.prompt.Input, &input)
			resp, err := c.request(ctx, "session/request_permission", map[string]any{
				"sessionId": session,
				"toolCall":  map[string]any{"toolCallId": ap.prompt.CallID, "title": ap.prompt.Tool, "name": ap.prompt.Tool, "status": "pending", "rawInput": input},
				"options": []map[string]string{
					{"optionId": "allow", "name": "Allow once", "kind": "allow_once"},
					{"optionId": "reject", "name": "Reject", "kind": "reject_once"},
				},
			})
			approved := false
			if err == nil {
				var outcome struct {
					Outcome struct {
						Outcome  string `json:"outcome"`
						OptionID string `json:"optionId"`
					} `json:"outcome"`
				}
				_ = json.Unmarshal(resp.Result, &outcome)
				approved = outcome.Outcome.Outcome == "selected" && outcome.Outcome.OptionID == "allow"
			}
			answers[ap.key] = approved
			if err != nil && errors.Is(err, context.Canceled) {
				_, _ = a.Resume(context.WithoutCancel(ctx), session, answers)
				return result, err
			}
		}
		var err error
		result, err = c.drainStream(session, st, a.ResumeStream(ctx, session, answers))
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

func acpStopReason(ctx context.Context, res *agent.Result) string {
	if errors.Is(ctx.Err(), context.Canceled) {
		return "cancelled"
	}
	if res != nil && res.Message != nil {
		switch res.Message.StopReason {
		case schema.StopMaxTokens:
			return "max_tokens"
		case schema.StopRefusal:
			return "refusal"
		}
	}
	return "end_turn"
}

func (c *acpConn) agent(ctx context.Context) (Agent, error) {
	f, ok := c.s.cfg.Agents.Factory(c.agentName)
	if !ok {
		return nil, errNotFound("agent")
	}
	return f(ctx)
}

func (c *acpConn) createSession(ctx context.Context, cwd string) (string, error) {
	if !filepath.IsAbs(cwd) {
		return "", errBadRequest("cwd must be absolute")
	}
	leaf := id.New("acp")
	thread := leaf
	if c.s.cfg.Auth != nil {
		thread = "system/system/" + leaf
	}
	h, err := c.s.cfg.Store.Create(ctx, log.Header{ID: thread, Meta: map[string]string{"agent": c.agentName, "acp.cwd": cwd}})
	if err != nil {
		return "", err
	}
	defer h.Close()
	return h.Header().ID, nil
}

func (c *acpConn) checkSession(ctx context.Context, session string) error {
	name, err := c.s.threadAgent(ctx, session, c.agentName)
	if err != nil {
		return err
	}
	if name != c.agentName {
		return errBadRequest("session belongs to another agent")
	}
	return nil
}

func (c *acpConn) replaySession(ctx context.Context, session string) error {
	h, err := c.s.cfg.Store.Open(ctx, session, log.ReadOnly)
	if err != nil {
		return err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return err
	}
	for _, e := range path {
		if !log.Message.Is(e) {
			continue
		}
		m, err := log.Message.Decode(e)
		if err != nil {
			continue
		}
		text := schemaTranscriptText(m)
		if text == "" {
			continue
		}
		kind := "agent_message_chunk"
		if m.Role == schema.RoleUser {
			kind = "user_message_chunk"
		}
		if err := c.notify(session, acpTextUpdate(kind, m.ID, text)); err != nil {
			return err
		}
	}
	return nil
}

func (c *acpConn) call(ctx context.Context, method string, raw json.RawMessage) (any, error) {
	switch method {
	case "initialize":
		var p struct {
			ProtocolVersion int `json:"protocolVersion"`
		}
		if err := acpDecode(raw, &p); err != nil {
			return nil, err
		}
		v := p.ProtocolVersion
		if v > 1 {
			v = 1
		}
		if v < 1 {
			return nil, errBadRequest("unsupported protocol version")
		}
		return map[string]any{
			"protocolVersion": v,
			"agentCapabilities": map[string]any{
				"loadSession":         true,
				"promptCapabilities":  map[string]bool{"image": false, "audio": false, "embeddedContext": false},
				"mcpCapabilities":     map[string]bool{"http": false, "sse": false},
				"sessionCapabilities": map[string]any{},
				"auth":                map[string]any{},
			},
			"authMethods": []any{},
			"agentInfo":   map[string]any{"name": "threads3", "title": "threads3 ACP adapter", "version": version.Version},
		}, nil
	case "session/new":
		var p struct {
			CWD        string            `json:"cwd"`
			MCPServers []json.RawMessage `json:"mcpServers"`
		}
		if err := acpDecode(raw, &p); err != nil {
			return nil, err
		}
		if len(p.MCPServers) != 0 {
			return nil, errBadRequest("client-supplied MCP servers are not supported")
		}
		session, err := c.createSession(ctx, p.CWD)
		if err != nil {
			return nil, err
		}
		c.sessionsMu.Lock()
		c.sessions[session] = &acpSession{}
		c.sessionsMu.Unlock()
		return map[string]string{"sessionId": session}, nil
	case "session/load":
		var p struct {
			SessionID  string            `json:"sessionId"`
			CWD        string            `json:"cwd"`
			MCPServers []json.RawMessage `json:"mcpServers"`
		}
		if err := acpDecode(raw, &p); err != nil {
			return nil, err
		}
		if !filepath.IsAbs(p.CWD) {
			return nil, errBadRequest("cwd must be absolute")
		}
		if len(p.MCPServers) != 0 {
			return nil, errBadRequest("client-supplied MCP servers are not supported")
		}
		if err := c.checkSession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		if err := c.replaySession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		c.sessionsMu.Lock()
		c.sessions[p.SessionID] = &acpSession{}
		c.sessionsMu.Unlock()
		return map[string]any{}, nil
	case "session/prompt":
		var p struct {
			SessionID string       `json:"sessionId"`
			Prompt    []acpContent `json:"prompt"`
		}
		if err := acpDecode(raw, &p); err != nil {
			return nil, err
		}
		if err := c.checkSession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		blocks, err := acpPromptBlocks(p.Prompt)
		if err != nil {
			return nil, err
		}
		runCtx, cancel := context.WithCancel(ctx)
		c.sessionsMu.Lock()
		sess := c.sessions[p.SessionID]
		if sess == nil {
			sess = &acpSession{}
			c.sessions[p.SessionID] = sess
		}
		sess.mu.Lock()
		sess.cancel = cancel
		sess.mu.Unlock()
		c.sessionsMu.Unlock()
		a, err := c.agent(runCtx)
		if err != nil {
			cancel()
			return nil, err
		}
		defer func() {
			sess.mu.Lock()
			sess.cancel = nil
			sess.mu.Unlock()
			cancel()
		}()
		st := &acpRunState{}
		result, err := c.drainStream(p.SessionID, st, a.Stream(runCtx, p.SessionID, agent.Input{Messages: []schema.Message{{Role: schema.RoleUser, Content: blocks}}}))
		if err == nil {
			result, err = c.resolveApprovals(runCtx, p.SessionID, st, a, result)
		}
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(runCtx.Err(), context.Canceled) {
				return map[string]string{"stopReason": "cancelled"}, nil
			}
			return nil, err
		}
		return map[string]string{"stopReason": acpStopReason(runCtx, result)}, nil
	default:
		return nil, errMethodNotFound(method)
	}
}

func (c *acpConn) cancelSession(session string) {
	c.sessionsMu.Lock()
	sess := c.sessions[session]
	c.sessionsMu.Unlock()
	if sess == nil {
		return
	}
	sess.mu.Lock()
	cancel := sess.cancel
	sess.mu.Unlock()
	if cancel != nil {
		cancel()
	} else {
		sess.cancelled = true
	}
}

// ServeACP serves Agent Client Protocol v1 over newline-delimited stdio
// JSON-RPC for one already-registered agent. Stdio is a trusted local
// transport; client-supplied MCP servers are rejected because the server's
// registered agent is already assembled.
func (s *Server) ServeACP(ctx context.Context, agentName string, r io.Reader, w io.Writer) error {
	if agentName == "" {
		return errBadRequest("agent is required")
	}
	if _, ok := s.cfg.Agents.Factory(agentName); !ok {
		return errNotFound("agent")
	}
	enc := json.NewEncoder(w)
	c := &acpConn{
		s: s, agentName: agentName,
		pending: map[string]chan acpWire{}, sessions: map[string]*acpSession{},
		write: func(v acpWire) error { return enc.Encode(v) },
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 4096), 4<<20)
	var wg sync.WaitGroup
	for sc.Scan() {
		var msg acpWire
		if err := json.Unmarshal(sc.Bytes(), &msg); err != nil {
			continue
		}
		if msg.Method == "" {
			c.pendingMu.Lock()
			ch := c.pending[string(msg.ID)]
			c.pendingMu.Unlock()
			if ch != nil {
				ch <- msg
			}
			continue
		}
		if msg.Method == "session/cancel" {
			var p struct {
				SessionID string `json:"sessionId"`
			}
			if json.Unmarshal(msg.Params, &p) == nil {
				c.cancelSession(p.SessionID)
			}
			continue
		}
		if len(msg.ID) == 0 {
			continue
		}
		wg.Add(1)
		go func(msg acpWire) {
			defer wg.Done()
			res, err := c.call(ctx, msg.Method, msg.Params)
			_ = c.respond(msg.ID, res, err)
		}(msg)
	}
	c.sessionsMu.Lock()
	for _, sess := range c.sessions {
		sess.mu.Lock()
		if sess.cancel != nil {
			sess.cancel()
		}
		sess.mu.Unlock()
	}
	c.sessionsMu.Unlock()
	wg.Wait()
	if err := sc.Err(); err != nil {
		return err
	}
	return nil
}
