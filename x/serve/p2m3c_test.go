package serve

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/tool"
)

type acpTestClient struct {
	t      *testing.T
	in     *io.PipeWriter
	lines  *bufio.Scanner
	mu     sync.Mutex
	nextID int
}

func newACPTestClient(t *testing.T, s *Server) *acpTestClient {
	t.Helper()
	pr, pw := io.Pipe()
	outR, outW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.ServeACP(ctx, "tester", pr, outW) }()
	c := &acpTestClient{t: t, in: pw, lines: bufio.NewScanner(outR)}
	c.lines.Buffer(make([]byte, 4096), 1<<20)
	t.Cleanup(func() {
		cancel()
		_ = pw.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("ACP server did not stop")
		}
		_ = outR.Close()
	})
	return c
}

func (c *acpTestClient) call(method string, params any) map[string]any {
	c.t.Helper()
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	c.mu.Unlock()
	raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if _, err := c.in.Write(append(raw, '\n')); err != nil {
		c.t.Fatal(err)
	}
	for c.lines.Scan() {
		var msg struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *rpcError       `json:"error"`
		}
		if err := json.Unmarshal(c.lines.Bytes(), &msg); err != nil {
			c.t.Fatal(err)
		}
		if msg.ID != id {
			continue
		}
		if msg.Error != nil {
			c.t.Fatalf("%s error: %+v", method, msg.Error)
		}
		var out map[string]any
		if err := json.Unmarshal(msg.Result, &out); err != nil {
			c.t.Fatal(err)
		}
		return out
	}
	c.t.Fatalf("no response to %s", method)
	return nil
}

func TestACPInitializeNewPromptAndLoad(t *testing.T) {
	s, _ := testServer(t, fake.Reply("hello acp"), fake.Reply("second"))
	c := newACPTestClient(t, s)
	init := c.call("initialize", map[string]any{"protocolVersion": 1})
	if init["protocolVersion"] != float64(1) {
		t.Fatalf("initialize %#v", init)
	}
	caps := init["agentCapabilities"].(map[string]any)
	if caps["loadSession"] != true {
		t.Fatalf("capabilities %#v", caps)
	}
	created := c.call("session/new", map[string]any{"cwd": "/tmp/project", "mcpServers": []any{}})
	session := created["sessionId"].(string)
	if session == "" {
		t.Fatalf("new %#v", created)
	}
	res := c.call("session/prompt", map[string]any{"sessionId": session, "prompt": []map[string]string{{"type": "text", "text": "hi"}}})
	if res["stopReason"] != "end_turn" {
		t.Fatalf("prompt %#v", res)
	}
	c.call("session/load", map[string]any{"sessionId": session, "cwd": "/tmp/project", "mcpServers": []any{}})
	res = c.call("session/prompt", map[string]any{"sessionId": session, "prompt": []map[string]any{{"type": "resource_link", "name": "doc", "uri": "file:///tmp/doc"}, {"type": "text", "text": "next"}}})
	if res["stopReason"] != "end_turn" {
		t.Fatalf("second prompt %#v", res)
	}
}

func TestACPRejectsUnsupportedInput(t *testing.T) {
	s, _ := testServer(t)
	c := newACPTestClient(t, s)
	created := c.call("session/new", map[string]any{"cwd": "/tmp", "mcpServers": []any{}})
	session := created["sessionId"].(string)
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	c.mu.Unlock()
	raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": map[string]any{"sessionId": session, "prompt": []map[string]string{{"type": "image", "data": "x", "mimeType": "image/png"}}}})
	if _, err := c.in.Write(append(raw, '\n')); err != nil {
		t.Fatal(err)
	}
	for c.lines.Scan() {
		var msg struct {
			ID    int       `json:"id"`
			Error *rpcError `json:"error"`
		}
		if json.Unmarshal(c.lines.Bytes(), &msg) != nil || msg.ID != id {
			continue
		}
		if msg.Error == nil || !strings.Contains(msg.Error.Message, "not supported") {
			t.Fatalf("response %+v", msg)
		}
		return
	}
	t.Fatal("no response")
}

func TestPresetProfilesControlSurfaces(t *testing.T) {
	layer, err := PresetProfile("sdk")
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{}
	if err := ApplyProfile(&cfg, layer); err != nil {
		t.Fatal(err)
	}
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("ok")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Agents = NewRegistry()
	cfg.Agents.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	cfg.Store = store
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r := httptest.NewRequest("GET", "/v1/agents", nil)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 404 {
		t.Fatalf("REST status %d", w.Code)
	}
	layer, err = PresetProfile("server")
	if err != nil {
		t.Fatal(err)
	}
	cfg = Config{}
	if err := ApplyProfile(&cfg, layer); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Surfaces) != 7 {
		t.Fatalf("server surfaces %#v", cfg.Surfaces)
	}
	layer, err = PresetProfile("headless")
	if err != nil {
		t.Fatal(err)
	}
	cfg = Config{}
	if err := ApplyProfile(&cfg, layer); err != nil {
		t.Fatal(err)
	}
	if cfg.Surfaces == nil || len(cfg.Surfaces) != 0 {
		t.Fatalf("headless surfaces %#v", cfg.Surfaces)
	}
}

func TestACPPermissionApprovesTool(t *testing.T) {
	var calls atomic.Int32
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("approved answer", false), nil
		})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{
		Name: "tester", Model: fake.Script(fake.CallID("c1", "lookup", `{}`), fake.Reply("done")), Store: store,
		Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := serverWithAgent(t, store, a)
	c := newACPTestClient(t, s)
	c.call("initialize", map[string]any{"protocolVersion": 1})
	created := c.call("session/new", map[string]any{"cwd": "/tmp", "mcpServers": []any{}})
	session := created["sessionId"].(string)
	c.mu.Lock()
	c.nextID++
	promptID := c.nextID
	c.mu.Unlock()
	raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": promptID, "method": "session/prompt", "params": map[string]any{"sessionId": session, "prompt": []map[string]string{{"type": "text", "text": "look"}}}})
	if _, err := c.in.Write(append(raw, '\n')); err != nil {
		t.Fatal(err)
	}
	for c.lines.Scan() {
		var msg struct {
			ID     int             `json:"id"`
			Method string          `json:"method"`
			Result json.RawMessage `json:"result"`
			Error  *rpcError       `json:"error"`
		}
		if err := json.Unmarshal(c.lines.Bytes(), &msg); err != nil {
			t.Fatal(err)
		}
		if msg.Method == "session/request_permission" {
			outcome := map[string]any{"outcome": map[string]string{"outcome": "selected", "optionId": "allow"}}
			raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": outcome})
			if _, err := c.in.Write(append(raw, '\n')); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if msg.ID != promptID {
			continue
		}
		if msg.Error != nil {
			t.Fatalf("prompt error %+v", msg.Error)
		}
		if !strings.Contains(string(msg.Result), `"stopReason":"end_turn"`) || calls.Load() != 1 {
			t.Fatalf("result %s calls=%d", msg.Result, calls.Load())
		}
		return
	}
	t.Fatal("no prompt response")
}
