package serve

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

type sdkTestClient struct {
	t       *testing.T
	encMu   sync.Mutex
	enc     *json.Encoder
	pending map[string]chan rpcResponse
	mu      sync.Mutex
	toolIn  chan sdkToolCall
	toolErr bool
}

func newSDKTestClient(t *testing.T, s *Server) (*sdkTestClient, func()) {
	t.Helper()
	serverInR, clientOutW := io.Pipe()
	clientInR, serverOutW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.ServeStdio(ctx, serverInR, serverOutW) }()
	c := &sdkTestClient{t: t, enc: json.NewEncoder(clientOutW), pending: map[string]chan rpcResponse{}, toolIn: make(chan sdkToolCall, 8)}
	go c.read(clientInR)
	cleanup := func() {
		cancel()
		_ = clientOutW.Close()
		_ = serverOutW.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("stdio server did not stop")
		}
	}
	return c, cleanup
}

func (c *sdkTestClient) read(r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 4096), 4<<20)
	for sc.Scan() {
		var msg rpcRequest
		if err := json.Unmarshal(sc.Bytes(), &msg); err != nil {
			continue
		}
		if msg.Method == "sdk.tool" {
			var call sdkToolCall
			_ = json.Unmarshal(msg.Params, &call)
			c.toolIn <- call
			content := []map[string]any{{"type": "text", "text": "tool-answer"}}
			if c.toolErr {
				c.write(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(msg.ID), "error": map[string]any{"code": -32000, "message": "host failure"}})
				continue
			}
			res := map[string]any{"content": content}
			c.write(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(msg.ID), "result": res})
			continue
		}
		var resp rpcResponse
		_ = json.Unmarshal(sc.Bytes(), &resp)
		key := string(resp.ID)
		c.mu.Lock()
		ch := c.pending[key]
		delete(c.pending, key)
		c.mu.Unlock()
		if ch != nil {
			ch <- resp
			close(ch)
		}
	}
}

func (c *sdkTestClient) write(v any) {
	c.encMu.Lock()
	defer c.encMu.Unlock()
	if err := c.enc.Encode(v); err != nil {
		c.t.Errorf("write rpc: %v", err)
	}
}

func (c *sdkTestClient) request(method string, params any) rpcResponse {
	id := "c-" + method + "-" + time.Now().Format("150405.000000000")
	ch := make(chan rpcResponse, 1)
	key := `"` + id + `"`
	c.mu.Lock()
	c.pending[key] = ch
	c.mu.Unlock()
	c.write(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	select {
	case resp := <-ch:
		return resp
	case <-time.After(3 * time.Second):
		c.t.Fatalf("timeout waiting for %s", method)
		return rpcResponse{}
	}
}

func TestSDKReverseToolStdio(t *testing.T) {
	fakeModel := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true}, Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	s, err := New(Config{Store: log.NewMemory(), SDK: SDKConfig{OpenModel: func(context.Context, string) (model.Model, error) { return fakeModel, nil }}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	client, cleanup := newSDKTestClient(t, s)
	defer cleanup()

	hello := client.request("sdk.hello", map[string]any{})
	if hello.Error != nil {
		t.Fatalf("hello error %+v", hello.Error)
	}
	created := client.request("threads.create", map[string]any{
		"model":        "fake",
		"instructions": "test agent",
		"tools": []map[string]any{{
			"name":         "lookup",
			"description":  "lookup a value",
			"input_schema": map[string]any{"type": "object"},
		}},
	})
	if created.Error != nil {
		t.Fatalf("create error %+v", created.Error)
	}
	thread, _ := created.Result.(map[string]any)["id"].(string)
	if thread == "" {
		raw, _ := json.Marshal(created.Result)
		t.Fatalf("missing thread id in %s", raw)
	}
	stream := client.request("runs.stream", map[string]any{"thread": thread, "prompt": "hi", "stream_id": "s1"})
	if stream.Error != nil {
		t.Fatalf("stream error %+v", stream.Error)
	}
	select {
	case call := <-client.toolIn:
		if call.CallID != "c1" || string(call.Input) != `{}` {
			t.Fatalf("reverse call %+v", call)
		}
	case <-time.After(time.Second):
		t.Fatal("reverse tool call was not requested")
	}
	if got := len(fakeModel.Requests()); got != 2 {
		t.Fatalf("model requests %d want 2", got)
	}
}

func TestSDKReverseToolWebSocket(t *testing.T) {
	fakeModel := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true}, Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	s, err := New(Config{Store: log.NewMemory(), SDK: SDKConfig{OpenModel: func(context.Context, string) (model.Model, error) { return fakeModel, nil }}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	httpServer := httptest.NewServer(s.Handler())
	defer httpServer.Close()
	u := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/rpc"
	ws, _, err := websocket.Dial(context.Background(), u, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close(websocket.StatusNormalClosure, "")

	var writeMu sync.Mutex
	write := func(v any) {
		writeMu.Lock()
		defer writeMu.Unlock()
		if err := wsjson.Write(context.Background(), ws, v); err != nil {
			t.Errorf("write ws: %v", err)
		}
	}
	pending := map[string]chan rpcResponse{}
	var pendingMu sync.Mutex
	toolCalls := make(chan sdkToolCall, 1)
	go func() {
		for {
			var msg rpcRequest
			if err := wsjson.Read(context.Background(), ws, &msg); err != nil {
				return
			}
			if msg.Method == "sdk.tool" {
				var call sdkToolCall
				_ = json.Unmarshal(msg.Params, &call)
				toolCalls <- call
				write(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(msg.ID), "result": map[string]any{"content": []map[string]any{{"type": "text", "text": "tool-answer"}}}})
				continue
			}
			var resp rpcResponse
			_ = json.Unmarshal(mustMarshal(msg), &resp)
			key := string(resp.ID)
			pendingMu.Lock()
			ch := pending[key]
			delete(pending, key)
			pendingMu.Unlock()
			if ch != nil {
				ch <- resp
				close(ch)
			}
		}
	}()
	request := func(method string, params any) rpcResponse {
		id := "ws-" + method
		ch := make(chan rpcResponse, 1)
		pendingMu.Lock()
		pending[`"`+id+`"`] = ch
		pendingMu.Unlock()
		write(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
		select {
		case resp := <-ch:
			return resp
		case <-time.After(3 * time.Second):
			t.Fatalf("timeout waiting for %s", method)
			return rpcResponse{}
		}
	}
	if resp := request("sdk.hello", map[string]any{}); resp.Error != nil {
		t.Fatalf("hello error %+v", resp.Error)
	}
	created := request("threads.create", map[string]any{"model": "fake", "tools": []map[string]any{{"name": "lookup", "input_schema": map[string]any{"type": "object"}}}})
	if created.Error != nil {
		t.Fatalf("create error %+v", created.Error)
	}
	thread, _ := created.Result.(map[string]any)["id"].(string)
	stream := request("runs.stream", map[string]any{"thread": thread, "prompt": "hi", "stream_id": "ws-stream"})
	if stream.Error != nil {
		t.Fatalf("stream error %+v", stream.Error)
	}
	select {
	case call := <-toolCalls:
		if call.Name != "lookup" || call.CallID != "c1" {
			t.Fatalf("reverse call %+v", call)
		}
	case <-time.After(time.Second):
		t.Fatal("reverse tool call was not requested")
	}
}

func TestSDKClientExceptionIsBusinessToolError(t *testing.T) {
	fakeModel := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true}, Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	s, err := New(Config{Store: log.NewMemory(), SDK: SDKConfig{OpenModel: func(context.Context, string) (model.Model, error) { return fakeModel, nil }}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	client, cleanup := newSDKTestClient(t, s)
	defer cleanup()
	client.toolErr = true
	created := client.request("threads.create", map[string]any{"model": "fake", "tools": []map[string]any{{"name": "lookup", "input_schema": map[string]any{"type": "object"}}}})
	if created.Error != nil {
		t.Fatalf("create error %+v", created.Error)
	}
	thread, _ := created.Result.(map[string]any)["id"].(string)
	stream := client.request("runs.stream", map[string]any{"thread": thread, "prompt": "hi", "stream_id": "err-stream"})
	if stream.Error != nil {
		t.Fatalf("stream error %+v", stream.Error)
	}
	requests := fakeModel.Requests()
	if len(requests) != 2 {
		t.Fatalf("model requests %d want 2", len(requests))
	}
	found := false
	for _, msg := range requests[1].Messages {
		for _, block := range msg.Content {
			if block.Type == schema.BlockToolResult && block.IsError {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("client exception was not returned as an error tool result: %+v", requests[1].Messages)
	}
}

func TestSDKAgentIsBoundToCreatingPrincipal(t *testing.T) {
	fakeModel := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true}, Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	s, err := New(Config{
		Store: log.NewMemory(),
		Auth: BearerAuth(map[string]Principal{
			"one": {Tenant: "t", User: "u1", Scopes: []string{ScopeRead, ScopeWrite, ScopeApprove}},
			"two": {Tenant: "t", User: "u2", Scopes: []string{ScopeRead, ScopeWrite, ScopeApprove}},
		}),
		SDK: SDKConfig{OpenModel: func(context.Context, string) (model.Model, error) { return fakeModel, nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	httpServer := httptest.NewServer(s.Handler())
	defer httpServer.Close()
	base := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/rpc"
	dial := func(token string) *websocket.Conn {
		ws, _, err := websocket.Dial(context.Background(), base, &websocket.DialOptions{HTTPHeader: map[string][]string{"Authorization": {"Bearer " + token}}})
		if err != nil {
			t.Fatal(err)
		}
		return ws
	}
	request := func(ws *websocket.Conn, id, method string, params any) rpcResponse {
		if err := wsjson.Write(context.Background(), ws, map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}); err != nil {
			t.Fatal(err)
		}
		var resp rpcResponse
		if err := wsjson.Read(context.Background(), ws, &resp); err != nil {
			t.Fatal(err)
		}
		return resp
	}
	owner := dial("one")
	defer owner.Close(websocket.StatusNormalClosure, "")
	created := request(owner, "create", "threads.create", map[string]any{"model": "fake", "tools": []map[string]any{{"name": "lookup", "input_schema": map[string]any{"type": "object"}}}})
	if created.Error != nil {
		t.Fatalf("create error %+v", created.Error)
	}
	agentName, _ := created.Result.(map[string]any)["agent"].(string)
	if agentName == "" {
		t.Fatalf("missing dynamic agent in %+v", created.Result)
	}
	attacker := dial("two")
	defer attacker.Close(websocket.StatusNormalClosure, "")
	attackerThread := request(attacker, "thread", "threads.create", map[string]any{"agent": agentName})
	if attackerThread.Error != nil {
		t.Fatalf("attacker thread create error %+v", attackerThread.Error)
	}
	thread, _ := attackerThread.Result.(map[string]any)["id"].(string)
	run := request(attacker, "run", "runs.stream", map[string]any{"agent": agentName, "thread": thread, "prompt": "hi", "stream_id": "attack"})
	if run.Error == nil || !strings.Contains(run.Error.Message, "forbidden") {
		t.Fatalf("cross-user run error %+v", run.Error)
	}
	queued := request(attacker, "queued", "runs.create", map[string]any{"agent": agentName, "thread": thread, "prompt": "hi"})
	if queued.Error != nil {
		t.Fatalf("queued run RPC error %+v", queued.Error)
	}
	queuedResult, _ := queued.Result.(map[string]any)
	if got, _ := queuedResult["error"].(string); !strings.Contains(got, "forbidden") {
		t.Fatalf("cross-user queued run result %+v", queued.Result)
	}
}

func TestSDKTransportCloseIsNotClientToolError(t *testing.T) {
	clientState := newRPCClientState()
	conn := rpcConn{client: clientState, write: func(rpcResponse) error { return nil }}
	done := make(chan error, 1)
	go func() {
		var out sdkToolResult
		done <- conn.invokeClient(context.Background(), "sdk.tool", map[string]any{}, &out)
	}()
	for range 1000 {
		clientState.mu.Lock()
		ready := len(clientState.pending) != 0
		clientState.mu.Unlock()
		if ready {
			break
		}
		time.Sleep(time.Millisecond)
	}
	clientState.close(io.ErrClosedPipe)
	if err := <-done; !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("transport close error %v", err)
	}
	var clientErr *rpcClientError
	if err := conn.invokeClient(context.Background(), "sdk.tool", map[string]any{}, nil); err == nil || errors.As(err, &clientErr) {
		t.Fatalf("closed transport classified as client error: %v", err)
	}
}

func mustMarshal(v any) []byte {
	raw, _ := json.Marshal(v)
	return raw
}

func TestJSONRPCReconcileBackground(t *testing.T) {
	s, calls, store := outcomeUnknownServer(t)
	defer s.Close()
	client, cleanup := newSDKTestClient(t, s)
	defer cleanup()
	handle, err := store.Open(t.Context(), "reconcile-bg", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(t.Context(), handle)
	_ = handle.Close()
	if err != nil {
		t.Fatal(err)
	}
	key := ""
	for _, entry := range entries {
		if log.Effect.Is(entry) {
			data, err := log.Effect.Decode(entry)
			if err != nil {
				t.Fatal(err)
			}
			if data.Phase == log.EffectPhaseStarted {
				key = data.Key
			}
		}
	}
	if key == "" {
		t.Fatal("no outcome-unknown effect")
	}
	resultRaw, err := json.Marshal(map[string]any{"content": []map[string]any{{"type": "text", "text": "charged"}}})
	if err != nil {
		t.Fatal(err)
	}
	resp := client.request("threads.reconcile", map[string]any{
		"thread":     "reconcile-bg",
		"key":        key,
		"background": true,
		"verdict": map[string]any{
			"applied":  true,
			"result":   json.RawMessage(resultRaw),
			"write_id": "rpc-reconcile-1",
		},
	})
	if resp.Error != nil {
		t.Fatalf("reconcile error %+v", resp.Error)
	}
	runID, _ := resp.Result.(map[string]any)["run"].(string)
	if runID == "" {
		t.Fatalf("background reconcile result %#v", resp.Result)
	}
	wait, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	run, err := s.WaitRun(wait, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" || run.Result == nil || run.Result.Text() != "done" || calls.Load() != 1 {
		t.Fatalf("json-rpc queued reconcile %+v calls=%d", run, calls.Load())
	}
}
