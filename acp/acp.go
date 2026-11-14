// Package acp serves an engine over the Agent Client Protocol (design 21
// T4; agentclientprotocol.com, protocol version 1): JSON-RPC 2.0 over a
// stream (stdio when an editor launches the agent). Each ACP session is
// one framework task; session/prompt submits a run and streams it back as
// session/update notifications (agent_message_chunk, agent_thought_chunk,
// tool_call, tool_call_update, plan); an approval the engine asks for
// becomes session/request_permission to the client (allow once / reject).
package acp

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/version"
)

// ProtocolVersion is the ACP major version served.
const ProtocolVersion = 1

// Server bridges one client connection to an engine: either Engine +
// Definition (in process), or any Backend (e.g. an app server over HTTP).
type Server struct {
	Engine *runtime.Engine
	// Definition returns the agent for a new session (cwd = the client's
	// absolute working directory).
	Definition func(cwd string) (agent.Definition, error)
	// Backend replaces Engine/Definition when set.
	Backend Backend
	Name    string // agentInfo.name (default "threads3")

	out    *json.Encoder
	outMu  sync.Mutex
	nextID atomic.Int64

	mu       sync.Mutex
	sessions map[string]*session           // sessionId → session
	waiting  map[int64]chan rpcResponse    // our requests to the client
	cancel   map[string]context.CancelFunc // sessionId → active prompt
}

type session struct {
	id string
	s  Session
}

// Backend runs the agent behind the protocol.
type Backend interface {
	// OpenSession starts an ACP session for the client's working directory.
	OpenSession(ctx context.Context, cwd string) (Session, error)
	Watch(ctx context.Context, runID string, afterSeq int64) (<-chan schema.Event, error)
	Get(ctx context.Context, runID string) (runtime.RunView, error)
	Cancel(ctx context.Context, runID string) error
	Decide(ctx context.Context, d runtime.Decision) error
}

// TreeWatcher is an optional Backend method: Watch plus the run's
// sub-agents' events (Event.Path set), relayed as thoughts and tool calls.
type TreeWatcher interface {
	WatchTree(ctx context.Context, runID string, afterSeq int64) (<-chan schema.Event, error)
}

// Session is one ACP session (one framework task).
type Session interface {
	// Prompt starts the run answering input and returns its id.
	Prompt(ctx context.Context, input []schema.Block) (runID string, err error)
}

// engineBackend serves Server.Engine with Server.Definition.
type engineBackend struct {
	*runtime.Engine
	def func(cwd string) (agent.Definition, error)
}

func (b engineBackend) OpenSession(_ context.Context, cwd string) (Session, error) {
	def, err := b.def(cwd)
	if err != nil {
		return nil, err
	}
	return &engineSession{e: b.Engine, def: def}, nil
}

type engineSession struct {
	e    *runtime.Engine
	def  agent.Definition
	task string
}

func (s *engineSession) Prompt(ctx context.Context, input []schema.Block) (string, error) {
	ref, err := s.e.Submit(ctx, runtime.SubmitRequest{TaskID: s.task, Definition: s.def, Input: input})
	if err != nil {
		return "", err
	}
	s.task = ref.TaskID
	return ref.RunID, nil
}

func (s *Server) backend() Backend {
	if s.Backend != nil {
		return s.Backend
	}
	return engineBackend{s.Engine, s.Definition}
}

type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	Result json.RawMessage
	Error  *rpcError
}

// Serve reads requests from in and writes responses and notifications to
// out until in ends or ctx is done.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	s.out = json.NewEncoder(out)
	s.sessions, s.waiting, s.cancel = map[string]*session{}, map[int64]chan rpcResponse{}, map[string]context.CancelFunc{}
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	var wg sync.WaitGroup
	defer wg.Wait()
	for sc.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := sc.Bytes()
		if len(strings.TrimSpace(string(line))) == 0 {
			continue
		}
		var m rpcMessage
		if err := json.Unmarshal(line, &m); err != nil {
			s.send(rpcMessage{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error"}})
			continue
		}
		if m.Method == "" { // a response to one of our requests
			var id int64
			if json.Unmarshal(m.ID, &id) == nil {
				s.mu.Lock()
				ch := s.waiting[id]
				delete(s.waiting, id)
				s.mu.Unlock()
				if ch != nil {
					ch <- rpcResponse{m.Result, m.Error}
				}
			}
			continue
		}
		wg.Add(1)
		go func(m rpcMessage) { // prompts run long: never block the reader
			defer wg.Done()
			res, rerr := s.handle(ctx, m)
			if len(m.ID) == 0 {
				return // notification
			}
			reply := rpcMessage{JSONRPC: "2.0", ID: m.ID}
			if rerr != nil {
				reply.Error = rerr
			} else {
				reply.Result, _ = json.Marshal(res)
			}
			s.send(reply)
		}(m)
	}
	return sc.Err()
}

func (s *Server) send(m rpcMessage) {
	s.outMu.Lock()
	defer s.outMu.Unlock()
	_ = s.out.Encode(m)
}

func (s *Server) notify(method string, params any) {
	b, _ := json.Marshal(params)
	s.send(rpcMessage{JSONRPC: "2.0", Method: method, Params: b})
}

// request calls the client and waits for its answer.
func (s *Server) request(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := s.nextID.Add(1)
	ch := make(chan rpcResponse, 1)
	s.mu.Lock()
	s.waiting[id] = ch
	s.mu.Unlock()
	b, _ := json.Marshal(params)
	idb, _ := json.Marshal(id)
	s.send(rpcMessage{JSONRPC: "2.0", ID: idb, Method: method, Params: b})
	select {
	case r := <-ch:
		if r.Error != nil {
			return nil, fmt.Errorf("%s", r.Error.Message)
		}
		return r.Result, nil
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.waiting, id)
		s.mu.Unlock()
		return nil, ctx.Err()
	}
}

func invalid(msg string) *rpcError { return &rpcError{Code: -32602, Message: msg} }

func (s *Server) handle(ctx context.Context, m rpcMessage) (any, *rpcError) {
	switch m.Method {
	case "initialize":
		name := s.Name
		if name == "" {
			name = "threads3"
		}
		return map[string]any{
			"protocolVersion": ProtocolVersion,
			"agentCapabilities": map[string]any{
				"loadSession":        false,
				"promptCapabilities": map[string]any{"image": true, "audio": false, "embeddedContext": true},
			},
			"agentInfo":   map[string]any{"name": name, "version": version.Version},
			"authMethods": []any{},
		}, nil
	case "authenticate":
		return map[string]any{}, nil
	case "session/new":
		var p struct {
			Cwd string `json:"cwd"`
		}
		_ = json.Unmarshal(m.Params, &p)
		if !strings.HasPrefix(p.Cwd, "/") {
			return nil, invalid("cwd must be an absolute path")
		}
		sess, err := s.backend().OpenSession(ctx, p.Cwd)
		if err != nil {
			return nil, invalid(err.Error())
		}
		id := fmt.Sprintf("sess_%d", s.nextID.Add(1))
		s.mu.Lock()
		s.sessions[id] = &session{id: id, s: sess}
		s.mu.Unlock()
		return map[string]any{"sessionId": id}, nil
	case "session/cancel":
		var p struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(m.Params, &p)
		s.mu.Lock()
		cancel := s.cancel[p.SessionID]
		s.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return nil, nil
	case "session/prompt":
		return s.prompt(ctx, m.Params)
	}
	return nil, &rpcError{Code: -32601, Message: "method not found: " + m.Method}
}

// promptBlocks converts ACP content blocks to engine input.
func promptBlocks(raw json.RawMessage) []schema.Block {
	var blocks []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		Data     string `json:"data"`
		MimeType string `json:"mimeType"`
		URI      string `json:"uri"`
		Name     string `json:"name"`
		Resource struct {
			URI  string `json:"uri"`
			Text string `json:"text"`
		} `json:"resource"`
	}
	_ = json.Unmarshal(raw, &blocks)
	var out []schema.Block
	for _, b := range blocks {
		switch b.Type {
		case "text":
			out = append(out, schema.Block{Type: schema.BlockText, Text: b.Text})
		case "resource":
			out = append(out, schema.Block{Type: schema.BlockText, Text: fmt.Sprintf("<resource uri=%q>\n%s\n</resource>", b.Resource.URI, b.Resource.Text)})
		case "resource_link":
			out = append(out, schema.Block{Type: schema.BlockText, Text: fmt.Sprintf("[file: %s %s]", b.Name, b.URI)})
		case "image":
			if data, err := base64.StdEncoding.DecodeString(b.Data); err == nil && len(data) > 0 {
				out = append(out, schema.Block{Type: schema.BlockImage, MediaType: b.MimeType, Data: data})
			}
		}
	}
	return out
}

func (s *Server) prompt(ctx context.Context, raw json.RawMessage) (any, *rpcError) {
	var p struct {
		SessionID string          `json:"sessionId"`
		Prompt    json.RawMessage `json:"prompt"`
	}
	_ = json.Unmarshal(raw, &p)
	s.mu.Lock()
	sess := s.sessions[p.SessionID]
	busy := s.cancel[p.SessionID] != nil
	s.mu.Unlock()
	if sess == nil {
		return nil, invalid("unknown session")
	}
	if busy {
		return nil, invalid("a prompt is already running in this session")
	}
	input := promptBlocks(p.Prompt)
	if len(input) == 0 {
		return nil, invalid("empty prompt")
	}
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.mu.Lock()
	s.cancel[p.SessionID] = cancel
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.cancel, p.SessionID)
		s.mu.Unlock()
	}()
	b := s.backend()
	runID, err := sess.s.Prompt(ctx, input)
	if err != nil {
		return nil, &rpcError{Code: -32603, Message: err.Error()}
	}
	ref := runtime.RunRef{RunID: runID}
	watch := b.Watch
	if tw, ok := b.(TreeWatcher); ok {
		watch = tw.WatchTree
	}
	ch, err := watch(ctx, ref.RunID, 0)
	if err != nil {
		return nil, &rpcError{Code: -32603, Message: err.Error()}
	}
	stop := ""
	for stop == "" {
		select {
		case <-pctx.Done():
			// session/cancel: stop the run, then answer "cancelled"
			if err := b.Cancel(context.WithoutCancel(ctx), ref.RunID); err != nil {
				slog.Warn("acp: cancel run", "run", ref.RunID, "err", err)
			}
			if ctx.Err() == nil {
				for ev := range ch {
					if ev.Type == schema.EventRunFinished && len(ev.Path) == 0 {
						break
					}
				}
			}
			return map[string]any{"stopReason": "cancelled"}, nil
		case ev, ok := <-ch:
			if !ok {
				stop = "end_turn"
				break
			}
			stop = s.relay(pctx, sess, ref.RunID, ev)
		}
	}
	if stop == "error" {
		v, _ := b.Get(ctx, ref.RunID)
		msg := "run failed"
		if v.Record.Error != nil {
			msg = v.Record.Error.Message
		}
		return nil, &rpcError{Code: -32603, Message: msg}
	}
	return map[string]any{"stopReason": stop}, nil
}

func toolKind(name string) string {
	switch {
	case name == "read_file" || name == "list_dir" || name == "read_blob":
		return "read"
	case name == "write_file" || name == "edit_file":
		return "edit"
	case name == "grep" || name == "glob" || name == "web_search" || name == "memory_search":
		return "search"
	case name == "bash" || name == "js_eval" || name == "run_code":
		return "execute"
	case name == "web_fetch":
		return "fetch"
	case name == "todo_write":
		return "think"
	}
	return "other"
}

// relay maps one engine event; returns the stop reason once the run ended.
func (s *Server) relay(ctx context.Context, sess *session, runID string, ev schema.Event) string {
	upd := func(u map[string]any) {
		s.notify("session/update", map[string]any{"sessionId": sess.id, "update": u})
	}
	if len(ev.Path) > 0 { // a sub-agent: its text is the parent's thinking
		if ev.RunID != "" {
			runID = ev.RunID // its tool calls and approvals belong to the child run
		}
		switch ev.Type {
		case schema.EventRunFinished:
			return ""
		case schema.EventMessageDelta:
			var d struct{ Type, Delta string }
			if json.Unmarshal(ev.Data, &d) == nil && d.Delta != "" {
				upd(map[string]any{"sessionUpdate": "agent_thought_chunk", "content": map[string]any{"type": "text", "text": d.Delta}})
			}
			return ""
		}
	}
	switch ev.Type {
	case schema.EventMessageDelta:
		var d struct{ Type, Delta string }
		if json.Unmarshal(ev.Data, &d) != nil || d.Delta == "" {
			break
		}
		switch d.Type {
		case "text_delta":
			upd(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": d.Delta}})
		case "thinking_delta":
			upd(map[string]any{"sessionUpdate": "agent_thought_chunk", "content": map[string]any{"type": "text", "text": d.Delta}})
		}
	case schema.EventToolProposed, schema.EventToolStarted:
		var d struct {
			CallID string `json:"call_id"`
			Name   string `json:"name"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		if ev.Type == schema.EventToolProposed {
			upd(map[string]any{"sessionUpdate": "tool_call", "toolCallId": d.CallID, "name": d.Name, "title": d.Name, "kind": toolKind(d.Name), "status": "pending", "rawInput": s.callInput(ctx, runID, d.CallID)})
		} else {
			upd(map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": d.CallID, "status": "in_progress"})
		}
	case schema.EventToolCompleted:
		var d struct {
			CallID  string `json:"call_id"`
			IsError bool   `json:"is_error"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		status := "completed"
		if d.IsError {
			status = "failed"
		}
		upd(map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": d.CallID, "status": status,
			"content": []any{map[string]any{"type": "content", "content": map[string]any{"type": "text", "text": s.callResult(ctx, runID, d.CallID)}}}})
	case schema.EventPlanUpdated:
		var d struct {
			Todos []struct{ Content, Status string } `json:"todos"`
		}
		if json.Unmarshal(ev.Data, &d) == nil {
			entries := []any{}
			for _, t := range d.Todos {
				entries = append(entries, map[string]any{"content": t.Content, "priority": "medium", "status": t.Status})
			}
			upd(map[string]any{"sessionUpdate": "plan", "entries": entries})
		}
	case schema.EventApprovalRequested:
		var d struct {
			CallID string `json:"call_id"`
			Name   string `json:"name"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		if d.Name == "ask_user" {
			go s.askQuestion(ctx, sess, runID, d.CallID)
		} else {
			go s.askPermission(ctx, sess, d.CallID, d.Name)
		}
	case schema.EventRunFinished:
		var d struct {
			Status string `json:"status"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		switch d.Status {
		case store.RunSucceeded:
			return "end_turn"
		case store.RunCancelled:
			return "cancelled"
		}
		return "error"
	}
	return ""
}

// askPermission relays an engine approval: allow once / reject; anything
// else (including a cancelled turn or an unknown answer) is a rejection.
func (s *Server) askPermission(ctx context.Context, sess *session, callID, name string) {
	res, err := s.request(ctx, "session/request_permission", map[string]any{
		"sessionId": sess.id,
		"toolCall":  map[string]any{"toolCallId": callID, "title": name, "kind": toolKind(name)},
		"options": []any{
			map[string]any{"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
			map[string]any{"optionId": "reject-once", "name": "Reject", "kind": "reject_once"},
		},
	})
	approve := false
	if err == nil {
		var r struct {
			Outcome struct {
				Outcome  string `json:"outcome"`
				OptionID string `json:"optionId"`
			} `json:"outcome"`
		}
		approve = json.Unmarshal(res, &r) == nil && r.Outcome.Outcome == "selected" && r.Outcome.OptionID == "allow-once"
	}
	s.decide(ctx, sess, runtime.Decision{CallID: callID, Approve: approve, Actor: "acp"})
}

// decide records the person's verdict. A failure (expired, decided
// elsewhere, store down) leaves the approval pending: it is logged and
// shown in the session instead of vanishing.
func (s *Server) decide(ctx context.Context, sess *session, d runtime.Decision) {
	err := s.backend().Decide(context.WithoutCancel(ctx), d)
	if err == nil {
		return
	}
	slog.Warn("acp: approval not recorded", "call", d.CallID, "err", err)
	s.notify("session/update", map[string]any{"sessionId": sess.id, "update": map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       map[string]any{"type": "text", "text": fmt.Sprintf("\n[approval for %s not recorded: %v]\n", d.CallID, err)},
	}})
}

// askQuestion relays an ask_user question: ACP has no free-text prompt, so
// each suggested answer becomes a permission option (choosing one approves
// the call with that answer); "answer in chat" declines with a note so the
// agent ends its turn and the person replies in their next prompt.
func (s *Server) askQuestion(ctx context.Context, sess *session, runID, callID string) {
	input := s.callInput(ctx, runID, callID)
	var q struct {
		Question string   `json:"question"`
		Options  []string `json:"options"`
	}
	_ = json.Unmarshal(input, &q)
	opts := []any{}
	for i, o := range q.Options {
		opts = append(opts, map[string]any{"optionId": fmt.Sprintf("answer-%d", i), "name": o, "kind": "allow_once"})
	}
	opts = append(opts, map[string]any{"optionId": "answer-in-chat", "name": "Answer in chat", "kind": "reject_once"})
	res, err := s.request(ctx, "session/request_permission", map[string]any{
		"sessionId": sess.id,
		"toolCall":  map[string]any{"toolCallId": callID, "title": q.Question, "kind": "think", "rawInput": input},
		"options":   opts,
	})
	d := runtime.Decision{CallID: callID, Actor: "acp",
		Message: "the user will answer in the chat: end your turn now and wait for their next message"}
	var r struct {
		Outcome struct {
			Outcome  string `json:"outcome"`
			OptionID string `json:"optionId"`
		} `json:"outcome"`
	}
	if err == nil && json.Unmarshal(res, &r) == nil && r.Outcome.Outcome == "selected" {
		var i int
		if _, serr := fmt.Sscanf(r.Outcome.OptionID, "answer-%d", &i); serr == nil && i >= 0 && i < len(q.Options) {
			m := map[string]json.RawMessage{}
			if json.Unmarshal(input, &m) == nil {
				m["answer"], _ = json.Marshal(q.Options[i])
				if b, merr := json.Marshal(m); merr == nil {
					d = runtime.Decision{CallID: callID, Actor: "acp", Approve: true, Input: b}
				}
			}
		}
	}
	s.decide(ctx, sess, d)
}

func (s *Server) call(ctx context.Context, runID, callID string) (store.CallRecord, bool) {
	v, err := s.backend().Get(ctx, runID)
	if err != nil {
		return store.CallRecord{}, false
	}
	for _, c := range v.Calls {
		if c.CallID == callID {
			return c, true
		}
	}
	return store.CallRecord{}, false
}

func (s *Server) callInput(ctx context.Context, runID, callID string) json.RawMessage {
	if c, ok := s.call(ctx, runID, callID); ok && len(c.Input) > 0 {
		return c.Input
	}
	return nil
}

func (s *Server) callResult(ctx context.Context, runID, callID string) string {
	c, ok := s.call(ctx, runID, callID)
	if !ok || c.Result == nil {
		return ""
	}
	var b strings.Builder
	for _, x := range c.Result.Content {
		if x.Type == schema.BlockText {
			b.WriteString(x.Text)
		}
	}
	if b.Len() > 16<<10 {
		return b.String()[:16<<10] + "…"
	}
	return b.String()
}
