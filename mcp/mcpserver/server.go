// Package mcpserver exposes threads3 tools and agents as a standard
// Model Context Protocol (MCP) server over stdio or Streamable HTTP
// using the Go standard library only. It speaks both modern (2026-07-28)
// and legacy (2025-11-25) MCP handshakes so any MCP host (Claude Desktop,
// Cursor, Windsurf, or threads3's own mcp.Connect) can connect out of the box.
package mcpserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/version"
)

// Config configures a Server.
type Config struct {
	// Name reported in serverInfo (default "threads3-mcp").
	Name string
	// Version reported in serverInfo (default version.Version).
	Version string
	// MaxBodyBytes caps HTTP JSON-RPC request bodies (default 4 MiB).
	MaxBodyBytes int64
}

// Server serves registered tool.Tool instances over MCP (stdio or HTTP).
// Safe for concurrent use.
type Server struct {
	cfg   Config
	mu    sync.RWMutex
	order []string
	tools map[string]tool.Tool
}

// New creates an MCP Server registering tools.
func New(cfg Config, tools ...tool.Tool) *Server {
	if cfg.Name == "" {
		cfg.Name = "threads3-mcp"
	}
	if cfg.Version == "" {
		cfg.Version = version.Version
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 4 << 20
	}
	s := &Server{cfg: cfg, tools: map[string]tool.Tool{}}
	for _, t := range tools {
		if t != nil {
			s.Register(t)
		}
	}
	return s
}

// Register adds or replaces a tool on the server.
func (s *Server) Register(t tool.Tool) {
	name := t.Spec().Name
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tools[name]; !exists {
		s.order = append(s.order, name)
	}
	s.tools[name] = t
}

// AgentRunner is satisfied by both *agentkit.Agent and *deep.Agent.
type AgentRunner interface {
	Chat(ctx context.Context, thread, prompt string, opts ...agentkit.InvokeOption) (*agentkit.Result, error)
}

// AgentTool wraps an agentkit.Agent or deep.Agent as a single MCP-callable
// tool accepting {"prompt": "...", "thread_id": "..."}.
func AgentTool(name, description string, a AgentRunner) tool.Tool {
	type in struct {
		Prompt   string `json:"prompt" desc:"Prompt or task for the agent"`
		ThreadID string `json:"thread_id,omitempty" desc:"Optional thread ID to continue a conversation"`
	}
	return tool.New(name, description, func(ctx context.Context, arg in) (string, error) {
		if strings.TrimSpace(arg.Prompt) == "" {
			return "", tool.UserError("prompt is required")
		}
		res, err := a.Chat(ctx, arg.ThreadID, arg.Prompt)
		if err != nil {
			return "", tool.UserError("agent error: %v", err)
		}
		if res.Interrupted() {
			return "", tool.UserError("agent paused for human approval on thread %s", res.Thread)
		}
		return res.Text(), nil
	})
}

type rpcMsg struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcErr         `json:"error,omitempty"`
}

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// ServeStdio serves newline-delimited JSON-RPC 2.0 MCP messages on r/w until
// EOF or ctx cancellation.
func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), int(max(s.cfg.MaxBodyBytes, 1<<20)))
	var wmu sync.Mutex
	writeResp := func(resp rpcMsg) error {
		b, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		wmu.Lock()
		defer wmu.Unlock()
		_, err = w.Write(b)
		return err
	}
	for sc.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var req rpcMsg
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			if werr := writeResp(rpcMsg{JSONRPC: "2.0", Error: &rpcErr{Code: -32700, Message: "parse error"}}); werr != nil {
				return werr
			}
			continue
		}
		resp, hasResp := s.handle(ctx, req)
		if !hasResp {
			continue
		}
		if err := writeResp(resp); err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// Handler returns an http.Handler serving Streamable HTTP MCP over POST.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var req rpcMsg
		body := http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
		if err := json.NewDecoder(body).Decode(&req); err != nil {
			writeHTTPJSON(w, http.StatusBadRequest, rpcMsg{JSONRPC: "2.0", Error: &rpcErr{Code: -32700, Message: "invalid JSON"}})
			return
		}
		resp, hasResp := s.handle(r.Context(), req)
		if !hasResp {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		if req.Method == "initialize" && r.Header.Get("Mcp-Session-Id") == "" {
			w.Header().Set("Mcp-Session-Id", id.New("mcpsess"))
		}
		writeHTTPJSON(w, http.StatusOK, resp)
	})
}

func writeHTTPJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handle(ctx context.Context, req rpcMsg) (rpcMsg, bool) {
	// JSON-RPC notification (no id): no response payload.
	isNotif := len(req.ID) == 0 || string(req.ID) == "null"
	res, rerr := s.dispatch(ctx, req)
	if isNotif {
		return rpcMsg{}, false
	}
	if rerr != nil {
		return rpcMsg{JSONRPC: "2.0", ID: req.ID, Error: rerr}, true
	}
	return rpcMsg{JSONRPC: "2.0", ID: req.ID, Result: res}, true
}

func (s *Server) dispatch(ctx context.Context, req rpcMsg) (any, *rpcErr) {
	switch req.Method {
	case "server/discover":
		return map[string]any{
			"resultType":        "discovery",
			"supportedVersions": []string{"2026-07-28", "2025-11-25"},
			"capabilities":      map[string]any{"tools": map[string]any{}},
			"serverInfo":        map[string]any{"name": s.cfg.Name, "version": s.cfg.Version},
		}, nil
	case "initialize":
		return map[string]any{
			"protocolVersion": "2025-11-25",
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": s.cfg.Name, "version": s.cfg.Version},
		}, nil
	case "notifications/initialized", "notifications/cancelled", "ping":
		return map[string]any{}, nil
	case "tools/list":
		return s.listTools(), nil
	case "tools/call":
		return s.callTool(ctx, req.Params)
	default:
		return nil, &rpcErr{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)}
	}
}

func (s *Server) listTools() map[string]any {
	s.mu.RLock()
	names := slices.Clone(s.order)
	tools := make([]map[string]any, 0, len(names))
	for _, n := range names {
		sp := s.tools[n].Spec()
		var inSchema any = map[string]any{"type": "object"}
		if len(sp.InputSchema) > 0 {
			var parsed any
			if json.Unmarshal(sp.InputSchema, &parsed) == nil {
				inSchema = parsed
			}
		}
		ann := map[string]any{
			"readOnlyHint":    sp.Effect == tool.EffectReadOnly,
			"destructiveHint": sp.Effect == tool.EffectExternalWrite || sp.Effect == tool.EffectExec,
			"idempotentHint":  sp.Idempotent,
		}
		tools = append(tools, map[string]any{
			"name":        sp.Name,
			"description": sp.Description,
			"inputSchema": inSchema,
			"annotations": ann,
		})
	}
	s.mu.RUnlock()
	return map[string]any{
		"resultType": "complete",
		"tools":      tools,
	}
}

func (s *Server) callTool(ctx context.Context, rawParams json.RawMessage) (any, *rpcErr) {
	var p struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(rawParams, &p); err != nil || p.Name == "" {
		return nil, &rpcErr{Code: -32602, Message: "invalid tools/call params"}
	}
	s.mu.RLock()
	t := s.tools[p.Name]
	s.mu.RUnlock()
	if t == nil {
		return nil, &rpcErr{Code: -32602, Message: fmt.Sprintf("unknown tool %q", p.Name)}
	}
	args := p.Arguments
	if len(args) == 0 || string(args) == "null" {
		args = json.RawMessage(`{}`)
	}
	if err := tool.Validate(t.Spec(), args); err != nil {
		return map[string]any{
			"isError": true,
			"content": []map[string]any{{"type": "text", "text": "invalid arguments: " + err.Error()}},
		}, nil
	}
	res, err := t.Execute(ctx, tool.Call{CallID: id.New("mcp"), Input: args})
	if err != nil {
		return map[string]any{
			"isError": true,
			"content": []map[string]any{{"type": "text", "text": err.Error()}},
		}, nil
	}
	content := make([]map[string]any, 0, len(res.Content))
	for _, b := range res.Content {
		switch b.Type {
		case schema.BlockText:
			content = append(content, map[string]any{"type": "text", "text": b.Text})
		case schema.BlockImage:
			content = append(content, map[string]any{"type": "image", "mimeType": b.MediaType, "data": b.Data})
		default:
			content = append(content, map[string]any{"type": "text", "text": b.Omitted()})
		}
	}
	if len(content) == 0 {
		content = append(content, map[string]any{"type": "text", "text": ""})
	}
	return map[string]any{
		"isError": res.IsError,
		"content": content,
	}, nil
}
