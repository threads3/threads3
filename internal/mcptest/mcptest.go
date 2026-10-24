// Package mcptest provides fake MCP servers for tests: an in-process
// HTTP handler and a stdio mode driven by re-executing the test binary.
// Both are switchable between modern (2026-07-28), legacy (2025-11-25)
// and broken behaviours.
package mcptest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Era selects the protocol the fake speaks.
type Era string

const (
	Modern Era = "modern"
	Legacy Era = "legacy"
	// Broken answers every request with a JSON-RPC -32601 and (for
	// stdio) still terminates like a legacy server that doesn't know
	// server/discover; used to exercise fallback paths.
	Broken Era = "broken"
)

// Server is a scripted MCP endpoint.
type Server struct {
	Era Era

	// DiscoverDelay delays the server/discover response; >5s triggers
	// the client probe timeout and forces legacy fallback.
	DiscoverDelay time.Duration
	// SupportedVersions overrides the discover/initialize version set.
	SupportedVersions []string
	// Tools are advertised by tools/list; ToolsPageSize>0 splits the
	// list into cursor pages.
	Tools         []Tool
	ToolsPageSize int
	// Call implements tools/call; default echoes {"echo": args}.
	Call func(name string, args map[string]any) any
	// CallCtx, when set, overrides Call and receives the request ctx
	// (HTTP only — use it to observe client cancellation).
	CallCtx func(ctx context.Context, name string, args map[string]any) any
	// OnRequest observes each JSON-RPC request (for header assertions).
	OnRequest func(method string, raw json.RawMessage)
	// CrashOnCall kills the process mid-call when the named tool is
	// invoked (stdio only).
	CrashOnCall string
	// RejectModern makes the fake answer modern probes with -32022 and
	// SupportedVersions — the unsupported-version path.
	RejectModern bool
	// SessionRequired makes the legacy HTTP fake emit and enforce
	// MCP-Session-Id.
	SessionRequired bool
	// CallDelay sleeps inside tools/call — lets cancellation tests
	// interleave.
	CallDelay time.Duration
	// StreamResponses serves request responses over text/event-stream
	// instead of a plain JSON body.
	StreamResponses bool
	// OnNotification observes JSON-RPC notifications (HTTP only).
	OnNotification func(method string, params json.RawMessage)

	reqCount atomic.Int64
}

// Tool is one advertised tool.
type Tool struct {
	Name         string         `json:"name"`
	Description  string         `json:"description,omitempty"`
	InputSchema  map[string]any `json:"inputSchema"`
	Annotations  map[string]any `json:"annotations,omitempty"`
	OutputSchema map[string]any `json:"outputSchema,omitempty"`
}

// DefaultTools is the standard fake toolset.
var DefaultTools = []Tool{
	{Name: "echo", Description: "echo args back",
		InputSchema: map[string]any{"type": "object"}},
	{Name: "ping", Description: "returns pong",
		InputSchema: map[string]any{"type": "object"}},
	{Name: "write_thing", Description: "writes",
		InputSchema: map[string]any{"type": "object"}},
}

func objectSchema(props ...string) map[string]any {
	p := map[string]any{}
	for _, k := range props {
		p[k] = map[string]any{"type": "string"}
	}
	return map[string]any{"type": "object", "properties": p}
}

func (s *Server) tools() []Tool {
	if s.Tools != nil {
		return s.Tools
	}
	return DefaultTools
}

func (s *Server) versions() []string {
	if s.SupportedVersions != nil {
		return s.SupportedVersions
	}
	if s.Era == Legacy {
		return []string{"2025-11-25"}
	}
	return []string{"2026-07-28"}
}

// --- JSON-RPC plumbing ---

type rpcMsg struct {
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcErr         `json:"error,omitempty"`
	JSONRPC string          `json:"jsonrpc"`
}

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func result(id json.RawMessage, v any) rpcMsg {
	return rpcMsg{JSONRPC: "2.0", ID: id, Result: v}
}

func errResp(id json.RawMessage, code int, msg string, data any) rpcMsg {
	return rpcMsg{JSONRPC: "2.0", ID: id, Error: &rpcErr{Code: code, Message: msg, Data: data}}
}

// handleRequest routes one JSON-RPC message for the configured era.
// modern is true once the server has decided the client is modern.
func (s *Server) handleRequest(ctx context.Context, m rpcMsg) (any, *rpcErr) {
	s.reqCount.Add(1)
	if s.OnRequest != nil {
		raw, _ := json.Marshal(m)
		s.OnRequest(m.Method, raw)
	}
	switch m.Method {
	case "server/discover":
		if s.Era == Modern {
			if s.DiscoverDelay > 0 {
				time.Sleep(s.DiscoverDelay)
			}
			if s.RejectModern {
				return nil, &rpcErr{Code: -32022, Message: "unsupported protocol version",
					Data: map[string]any{"supported": s.versions()}}
			}
			return map[string]any{
				"resultType":        "discovery",
				"supportedVersions": s.versions(),
				"capabilities":      map[string]any{"tools": map[string]any{}},
			}, nil
		}
		// Legacy and broken servers don't know server/discover.
		return nil, &rpcErr{Code: -32601, Message: "method not found"}
	case "initialize":
		if s.Era == Legacy || s.Era == Broken {
			return map[string]any{
				"protocolVersion": "2025-11-25",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "mcptest", "version": "0"},
			}, nil
		}
		return nil, &rpcErr{Code: -32601, Message: "method not found"}
	case "tools/list":
		return s.listTools(m.Params)
	case "tools/call":
		var p struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		json.Unmarshal(m.Params, &p)
		if s.CrashOnCall != "" && p.Name == s.CrashOnCall {
			os.Exit(1)
		}
		return s.callTool(ctx, p.Name, p.Arguments), nil
	case "notifications/initialized", "notifications/cancelled":
		return map[string]any{}, nil
	case "ping":
		return map[string]any{}, nil
	}
	return nil, &rpcErr{Code: -32601, Message: "method not found"}
}

func (s *Server) listTools(params json.RawMessage) (any, *rpcErr) {
	var p struct {
		Cursor string `json:"cursor"`
	}
	json.Unmarshal(params, &p)
	tools := s.tools()
	rt := map[string]any{"tools": tools}
	if s.Era == Modern {
		rt["resultType"] = "complete"
	}
	if s.ToolsPageSize > 0 && s.ToolsPageSize < len(tools) {
		start := 0
		if p.Cursor != "" {
			fmt.Sscanf(p.Cursor, "%d", &start)
		}
		end := start + s.ToolsPageSize
		if end > len(tools) {
			end = len(tools)
		}
		rt["tools"] = tools[start:end]
		if end < len(tools) {
			rt["nextCursor"] = fmt.Sprintf("%d", end)
		}
	}
	return rt, nil
}

func (s *Server) callTool(ctx context.Context, name string, args map[string]any) any {
	if s.CallDelay > 0 {
		select {
		case <-time.After(s.CallDelay):
		case <-ctx.Done():
		}
	}
	if s.CallCtx != nil {
		return s.CallCtx(ctx, name, args)
	}
	if s.Call != nil {
		return s.Call(name, args)
	}
	out, _ := json.Marshal(args)
	return map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": "echo " + string(out)},
		},
	}
}

// --- stdio re-exec ---

// StdioArgs returns the argv for spawning a stdio fake via a helper
// binary: the test binary re-executes itself under env control.
func StdioEnv(era Era) []string {
	return []string{
		"MCPTEST_STDIO=1",
		"MCPTEST_ERA=" + string(era),
	}
}

// RunStdioIfRequested runs the stdio fake when MCPTEST_STDIO=1 and
// returns true (the caller — TestMain — should then exit).
func RunStdioIfRequested() bool {
	if os.Getenv("MCPTEST_STDIO") != "1" {
		return false
	}
	s := &Server{Era: Era(os.Getenv("MCPTEST_ERA"))}
	if v := os.Getenv("MCPTEST_DELAY"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			s.DiscoverDelay = d
		}
	}
	if os.Getenv("MCPTEST_REJECT_MODERN") == "1" {
		s.RejectModern = true
		s.SupportedVersions = []string{"2026-07-28"}
	}
	if v := os.Getenv("MCPTEST_CALL_DELAY"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			s.CallDelay = d
		}
	}
	s.CrashOnCall = os.Getenv("MCPTEST_CRASH_ON")
	s.runStdio()
	return true
}

func (s *Server) runStdio() {
	in := bufio.NewReader(os.Stdin)
	enc := json.NewEncoder(os.Stdout)
	for {
		line, err := in.ReadBytes('\n')
		if len(line) > 0 {
			var m rpcMsg
			if err := json.Unmarshal(line, &m); err == nil {
				if len(m.ID) == 0 {
					if m.Method == "notifications/cancelled" {
						fmt.Fprintln(os.Stderr, "CANCELLED")
					}
					continue // notifications: no reply
				}
				res, rerr := s.handleRequest(context.Background(), m)
				var out rpcMsg
				if rerr != nil {
					out = errResp(m.ID, rerr.Code, rerr.Message, rerr.Data)
				} else {
					out = result(m.ID, res)
				}
				enc.Encode(out)
			}
		}
		if err != nil {
			return
		}
	}
}

// --- HTTP handler ---

// Handler returns an http.Handler speaking the fake's configured era.
func (s *Server) Handler() http.Handler {
	var mu sync.Mutex
	sessions := map[string]bool{}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			mu.Lock()
			delete(sessions, r.Header.Get("Mcp-Session-Id"))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var m rpcMsg
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Legacy session enforcement.
		isInit := m.Method == "initialize"
		sid := r.Header.Get("Mcp-Session-Id")
		if s.Era == Legacy && s.SessionRequired && !isInit {
			mu.Lock()
			ok := sessions[sid]
			mu.Unlock()
			if !ok {
				if sid == "" {
					w.WriteHeader(http.StatusBadRequest)
				} else {
					w.WriteHeader(http.StatusNotFound)
				}
				return
			}
		}
		if len(m.ID) == 0 {
			if s.OnNotification != nil {
				s.OnNotification(m.Method, m.Params)
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}
		res, rerr := s.handleRequest(r.Context(), m)
		var out rpcMsg
		if rerr != nil {
			out = errResp(m.ID, rerr.Code, rerr.Message, rerr.Data)
		} else {
			out = result(m.ID, res)
		}
		if s.Era == Legacy && isInit && s.SessionRequired {
			newSID := fmt.Sprintf("sess-%d", time.Now().UnixNano())
			mu.Lock()
			sessions[newSID] = true
			mu.Unlock()
			w.Header().Set("Mcp-Session-Id", newSID)
		}
		if s.StreamResponses {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			b, _ := json.Marshal(out)
			fmt.Fprintf(w, "event: message\ndata: %s\n\n", b)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if rerr != nil && strings.HasPrefix(m.Method, "server/") {
			w.WriteHeader(http.StatusBadRequest)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		json.NewEncoder(w).Encode(out)
	})
}
