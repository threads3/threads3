package serve

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  any             `json:"params,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type errMethodNotFound string

func (e errMethodNotFound) Error() string { return "method not found: " + string(e) }

func rpcErr(err error) *rpcError {
	code := -32000
	var nf errNotFound
	var bad errBadRequest
	switch {
	case errors.Is(err, ErrForbidden):
		code = -32403
	case errors.Is(err, ErrUnauthenticated):
		code = -32401
	case errors.As(err, &nf), errors.Is(err, log.ErrNotFound):
		code = -32004
	case errors.As(err, &bad), errors.Is(err, log.ErrInvalid):
		code = -32602
	}
	var mnf errMethodNotFound
	if errors.As(err, &mnf) {
		code = -32601
	}
	return &rpcError{Code: code, Message: err.Error()}
}

type rpcConn struct {
	s         *Server
	principal Principal
	trusted   bool
	write     func(rpcResponse) error
}

func (c rpcConn) check(ctx context.Context, thread, scope string) error {
	if c.s.cfg.Auth == nil || c.trusted {
		return nil
	}
	if !hasScope(c.principal, scope) && !hasScope(c.principal, ScopeAdmin) {
		return ErrForbidden
	}
	checkThread := thread
	if info, err := c.s.cfg.Store.Stat(ctx, thread); err == nil {
		checkThread = info.Header.ID
	}
	if !principalThreadAccess(c.principal, checkThread) {
		return ErrForbidden
	}
	return nil
}

func (c rpcConn) notify(method string, params any) error {
	if c.write == nil {
		return nil
	}
	return c.write(rpcResponse{JSONRPC: "2.0", Method: method, Params: params})
}

func (c rpcConn) agentFor(ctx context.Context, thread, requested string) (Agent, string, error) {
	name, err := c.s.threadAgent(ctx, thread, requested)
	if err != nil {
		return nil, "", err
	}
	a, err := c.s.agent(ctx, name)
	return a, name, err
}

func params(v json.RawMessage, out any) error {
	if len(v) == 0 {
		return errBadRequest("params are required")
	}
	return json.Unmarshal(v, out)
}

func (c rpcConn) call(ctx context.Context, method string, raw json.RawMessage) (any, error) {
	s := c.s
	switch method {
	case "agents.list":
		if s.cfg.Auth != nil && !hasScope(c.principal, ScopeRead) && !hasScope(c.principal, ScopeAdmin) {
			return nil, ErrForbidden
		}
		return map[string]any{"agents": s.cfg.Agents.Catalog()}, nil
	case "threads.create":
		var p struct{ Agent, ID string }
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if p.Agent == "" {
			return nil, errBadRequest("agent is required")
		}
		if _, ok := s.cfg.Agents.Factory(p.Agent); !ok {
			return nil, errNotFound("agent")
		}
		if c.s.cfg.Auth != nil {
			if !hasScope(c.principal, ScopeWrite) && !hasScope(c.principal, ScopeAdmin) {
				return nil, ErrForbidden
			}
			if p.ID == "" {
				p.ID = c.principal.Tenant + "/" + c.principal.User + "/" + id.New("thread")
			}
			if err := c.check(ctx, p.ID, ScopeWrite); err != nil {
				return nil, err
			}
		}
		h, err := s.cfg.Store.Create(ctx, log.Header{ID: p.ID, Meta: map[string]string{"agent": p.Agent}})
		if err != nil {
			return nil, err
		}
		id := h.Header().ID
		if err := h.Close(); err != nil {
			return nil, err
		}
		return map[string]string{"id": id, "agent": p.Agent}, nil
	case "threads.get":
		var p struct{ ID string }
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if err := c.check(ctx, p.ID, ScopeRead); err != nil {
			return nil, err
		}
		info, err := s.cfg.Store.Stat(ctx, p.ID)
		if err != nil {
			return nil, err
		}
		status, pending, err := s.projectThread(ctx, p.ID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"id": info.Header.ID, "agent": info.Header.Meta["agent"], "entries": info.Entries, "updated": info.Updated, "parent": info.Header.Parent, "forked_at": info.Header.ForkedAt, "status": status, "pending": pending}, nil
	case "threads.entries":
		var p struct {
			ID          string
			From, Limit int64
		}
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if err := c.check(ctx, p.ID, ScopeRead); err != nil {
			return nil, err
		}
		if p.From < 0 || p.Limit < 0 || p.Limit > int64(^uint(0)>>1) {
			return nil, errBadRequest("invalid entry range")
		}
		h, err := s.cfg.Store.Open(ctx, p.ID, log.ReadOnly)
		if err != nil {
			return nil, err
		}
		defer h.Close()
		es, err := h.Read(ctx, p.From, int(p.Limit))
		return map[string]any{"entries": es}, err
	case "runs.create":
		var p struct {
			Agent, Thread, Prompt string
			Messages              []schema.Message
			Background            bool
		}
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if err := c.check(ctx, p.Thread, ScopeWrite); err != nil {
			return nil, err
		}
		if p.Prompt != "" && len(p.Messages) != 0 || p.Prompt == "" && len(p.Messages) == 0 {
			return nil, errBadRequest("exactly one of prompt or messages is required")
		}
		agentName, err := s.threadAgent(ctx, p.Thread, p.Agent)
		if err != nil {
			return nil, err
		}
		in := agent.Input{Messages: p.Messages}
		if p.Prompt != "" {
			in = agent.Prompt(p.Prompt)
		}
		id, err := s.EnqueueRunFor(ctx, c.principal.Tenant, agentName, p.Thread, in)
		if err != nil {
			return nil, err
		}
		if p.Background {
			return map[string]string{"run": id}, nil
		}
		return s.WaitRun(ctx, id)
	case "runs.get":
		var p struct{ Thread, Run string }
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if err := c.check(ctx, p.Thread, ScopeRead); err != nil {
			return nil, err
		}
		return s.Run(ctx, p.Thread, p.Run)
	case "runs.cancel":
		var p struct{ Thread, Run string }
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if err := c.check(ctx, p.Thread, ScopeWrite); err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, s.CancelRun(ctx, p.Thread, p.Run)
	case "runs.stream":
		var p struct {
			Agent, Thread, Prompt string
			Messages              []schema.Message
			From                  *int64
		}
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if p.From != nil && *p.From < 0 {
			return nil, errBadRequest("from must be non-negative")
		}
		if err := c.check(ctx, p.Thread, ScopeWrite); err != nil {
			return nil, err
		}
		a, agentName, err := c.agentFor(ctx, p.Thread, p.Agent)
		if err != nil {
			return nil, err
		}
		quota, err := s.admitQuota(ctx, c.principal.Tenant, agentName, p.Thread)
		if err != nil {
			return nil, err
		}
		tokens := int64(0)
		defer func() { quota.Done(tokens) }()
		in := agent.Input{Messages: p.Messages}
		if p.Prompt != "" {
			in = agent.Prompt(p.Prompt)
		}
		seq := a.Stream(ctx, p.Thread, in)
		if p.From != nil {
			seq = a.StreamFrom(ctx, p.Thread, in, *p.From)
		}
		var result *agent.Result
		for ev, err := range seq {
			if ev.Kind == agent.EventResult {
				result = ev.Result
			}
			if err != nil {
				tokens = runTokens(&Run{Result: result})
				return nil, err
			}
			if err := c.notify("run.event", ev); err != nil {
				return nil, err
			}
		}
		tokens = runTokens(&Run{Result: result})
		return map[string]bool{"ok": true}, nil
	case "threads.resume":
		var p struct {
			Agent, Thread string
			Answers       map[string]any
			Stream        bool
			From          *int64
		}
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if p.From != nil && *p.From < 0 {
			return nil, errBadRequest("from must be non-negative")
		}
		if err := c.check(ctx, p.Thread, ScopeApprove); err != nil {
			return nil, err
		}
		a, agentName, err := c.agentFor(ctx, p.Thread, p.Agent)
		if err != nil {
			return nil, err
		}
		quota, err := s.admitQuota(ctx, c.principal.Tenant, agentName, p.Thread)
		if err != nil {
			return nil, err
		}
		tokens := int64(0)
		defer func() { quota.Done(tokens) }()
		if !p.Stream {
			res, err := a.Resume(ctx, p.Thread, p.Answers)
			tokens = runTokens(&Run{Result: res})
			return res, err
		}
		seq := a.ResumeStream(ctx, p.Thread, p.Answers)
		if p.From != nil {
			seq = a.ResumeStreamFrom(ctx, p.Thread, p.Answers, *p.From)
		}
		var result *agent.Result
		for ev, err := range seq {
			if ev.Kind == agent.EventResult {
				result = ev.Result
			}
			if err != nil {
				tokens = runTokens(&Run{Result: result})
				return nil, err
			}
			if err := c.notify("run.event", ev); err != nil {
				return nil, err
			}
		}
		tokens = runTokens(&Run{Result: result})
		return map[string]bool{"ok": true}, nil
	case "threads.reconcile":
		var p struct {
			Agent, Thread, Key string
			Verdict            struct {
				Applied *bool           `json:"applied"`
				Result  json.RawMessage `json:"result,omitempty"`
				Note    string          `json:"note,omitempty"`
			}
		}
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if err := c.check(ctx, p.Thread, ScopeApprove); err != nil {
			return nil, err
		}
		a, agentName, err := c.agentFor(ctx, p.Thread, p.Agent)
		if err != nil {
			return nil, err
		}
		if p.Verdict.Applied == nil {
			return nil, errBadRequest("verdict.applied is required")
		}
		verdict := durable.Verdict{Applied: *p.Verdict.Applied, Note: p.Verdict.Note}
		if len(p.Verdict.Result) != 0 {
			var outcome agent.ToolOutcome
			if err := json.Unmarshal(p.Verdict.Result, &outcome); err == nil && (len(outcome.Result.Content) != 0 || len(outcome.Entries) != 0) {
				verdict.Result = outcome
			} else {
				var tr tool.Result
				if err := json.Unmarshal(p.Verdict.Result, &tr); err != nil {
					return nil, errBadRequest("invalid verdict.result")
				}
				verdict.Result = tr
			}
		}
		quota, err := s.admitQuota(ctx, c.principal.Tenant, agentName, p.Thread)
		if err != nil {
			return nil, err
		}
		tokens := int64(0)
		defer func() { quota.Done(tokens) }()
		res, err := a.Reconcile(ctx, p.Thread, p.Key, verdict)
		tokens = runTokens(&Run{Result: res})
		return res, err
	case "threads.steer":
		var p struct {
			Agent, Thread string
			Messages      []schema.Message
		}
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if err := c.check(ctx, p.Thread, ScopeWrite); err != nil {
			return nil, err
		}
		a, _, err := c.agentFor(ctx, p.Thread, p.Agent)
		if err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, a.Steer(ctx, p.Thread, p.Messages...)
	case "threads.fork":
		var p struct{ Thread, ID, At string }
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if err := c.check(ctx, p.Thread, ScopeWrite); err != nil {
			return nil, err
		}
		if c.s.cfg.Auth != nil {
			if p.ID == "" {
				p.ID = c.principal.Tenant + "/" + c.principal.User + "/" + id.New("thread")
			}
			if err := c.check(ctx, p.ID, ScopeWrite); err != nil {
				return nil, err
			}
		}
		src, err := s.cfg.Store.Open(ctx, p.Thread, log.ReadOnly)
		if err != nil {
			return nil, err
		}
		defer src.Close()
		if p.At != "" {
			all, err := log.All(ctx, src)
			if err != nil {
				return nil, err
			}
			path, err := log.Path(all, src.Leaf())
			if err != nil {
				return nil, err
			}
			var target log.Entry
			for _, e := range path {
				if e.ID == p.At {
					target = e
					break
				}
			}
			if target.ID == "" {
				return nil, errBadRequest("fork target is not on the active branch")
			}
			switch target.Type {
			case log.Step.Name(), log.Await.Name(), log.Effect.Name(), log.Reconcile.Name():
			default:
				return nil, errBadRequest("fork target must be a durable execution boundary")
			}
		}
		meta := map[string]string{}
		for k, v := range src.Header().Meta {
			meta[k] = v
		}
		h, err := log.Fork(ctx, s.cfg.Store, src, p.At, log.Header{ID: p.ID, Meta: meta})
		if err != nil {
			return nil, err
		}
		forked := h.Header().ID
		if err := h.Close(); err != nil {
			return nil, err
		}
		return map[string]string{"id": forked}, nil
	case "triggers.invoke":
		var p struct {
			ID   string          `json:"id"`
			Body json.RawMessage `json:"body"`
		}
		if err := params(raw, &p); err != nil {
			return nil, err
		}
		if len(p.Body) == 0 {
			return nil, errBadRequest("body is required")
		}
		for _, t := range s.cfg.Webhooks {
			if t.ID != p.ID {
				continue
			}
			if err := c.check(ctx, t.Thread, ScopeWrite); err != nil {
				return nil, err
			}
			prompt := t.Template
			if prompt == "" {
				prompt = string(p.Body)
			} else {
				prompt = strings.ReplaceAll(prompt, "{{body}}", string(p.Body))
			}
			run, err := s.EnqueueRunFor(ctx, webhookTenant(t), t.Agent, t.Thread, agent.Prompt(prompt))
			if err != nil {
				return nil, err
			}
			return map[string]string{"run": run}, nil
		}
		return nil, errNotFound("trigger")
	default:
		return nil, errMethodNotFound(method)
	}
}

func (c rpcConn) serve(ctx context.Context, read func(*rpcRequest) error, write func(rpcResponse) error) error {
	c.write = write
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for {
		var req rpcRequest
		if err := read(&req); err != nil {
			wg.Wait()
			return err
		}
		if req.JSONRPC != "2.0" || req.Method == "" {
			if len(req.ID) != 0 {
				if err := write(rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: &rpcError{Code: -32600, Message: "invalid JSON-RPC request"}}); err != nil {
					wg.Wait()
					return err
				}
			}
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if len(req.ID) == 0 {
				_, _ = c.call(ctx, req.Method, req.Params)
				return
			}
			res, err := c.call(ctx, req.Method, req.Params)
			resp := rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: res}
			if err != nil {
				resp.Result = nil
				resp.Error = rpcErr(err)
			}
			_ = write(resp)
		}()
	}
}

// ServeStdio serves newline-delimited JSON-RPC 2.0. Stdio is a trusted local
// transport and uses the tenant:admin principal when Auth is configured.
func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error {
	p := Principal{Tenant: "local", User: "local", Scopes: []string{"*"}}
	if s.cfg.Auth != nil {
		p.Tenant, p.User = "system", "system"
	}
	c := rpcConn{s: s, principal: p, trusted: true}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 4096), 4<<20)
	enc := json.NewEncoder(w)
	var writeMu sync.Mutex
	err := c.serve(ctx, func(req *rpcRequest) error {
		if !sc.Scan() {
			if err := sc.Err(); err != nil {
				return err
			}
			return io.EOF
		}
		return json.Unmarshal(sc.Bytes(), req)
	}, func(resp rpcResponse) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return enc.Encode(resp)
	})
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (s *Server) handleRPC(w http.ResponseWriter, r *http.Request) {
	p := Principal{Tenant: "local", User: "local", Scopes: []string{"*"}}
	if s.cfg.Auth != nil {
		var err error
		p, err = s.cfg.Auth.Authenticate(r.Context(), r)
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
			return
		}
	}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer ws.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	c := rpcConn{s: s, principal: p}
	var mu sync.Mutex
	_ = c.serve(ctx, func(req *rpcRequest) error {
		err := wsjson.Read(ctx, ws, req)
		if err != nil {
			cancel()
		}
		return err
	}, func(resp rpcResponse) error {
		mu.Lock()
		defer mu.Unlock()
		return wsjson.Write(ctx, ws, resp)
	})
}
