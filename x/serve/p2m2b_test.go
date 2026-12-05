package serve

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
)

func authServer(t *testing.T, cfg Config) *Server {
	t.Helper()
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello"), fake.Reply("again")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	cfg.Agents = reg
	cfg.Store = store
	if cfg.Workers == 0 {
		cfg.Workers = 1
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func request(t *testing.T, h http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var r *http.Request
	if body == nil {
		r = httptest.NewRequest(method, path, nil)
	} else {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = httptest.NewRequest(method, path, bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestBearerAuthScopesAndTenantIsolation(t *testing.T) {
	s := authServer(t, Config{Auth: BearerAuth(map[string]Principal{
		"alice-token": {Tenant: "tenant", User: "alice", Scopes: []string{ScopeRead, ScopeWrite}},
		"bob-token":   {Tenant: "tenant", User: "bob", Scopes: []string{ScopeRead, ScopeWrite}},
		"admin-token": {Tenant: "tenant", User: "ops", Scopes: []string{ScopeAdmin}},
	})})
	h := s.Handler()
	if w := request(t, h, "GET", "/v1/agents", "", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated: %d", w.Code)
	}
	w := request(t, h, "POST", "/v1/threads", "alice-token", map[string]string{"agent": "tester"})
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	var created struct{ ID string }
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil || !strings.HasPrefix(created.ID, "tenant/alice/") {
		t.Fatalf("created %#v: %v", created, err)
	}
	escaped := url.PathEscape(created.ID)
	if w := request(t, h, "GET", "/v1/threads/"+escaped, "bob-token", nil); w.Code != http.StatusNotFound {
		t.Fatalf("cross-user read: %d %s", w.Code, w.Body)
	}
	if w := request(t, h, "GET", "/v1/threads/"+escaped, "alice-token", nil); w.Code != http.StatusOK {
		t.Fatalf("owner read: %d %s", w.Code, w.Body)
	}
	if w := request(t, h, "GET", "/v1/threads/"+escaped, "admin-token", nil); w.Code != http.StatusOK {
		t.Fatalf("admin read: %d %s", w.Code, w.Body)
	}
	w = request(t, h, "POST", "/v1/threads", "alice-token", map[string]string{"agent": "tester", "id": "tenant/bob/stolen"})
	if w.Code != http.StatusNotFound {
		t.Fatalf("foreign namespace create: %d %s", w.Code, w.Body)
	}
}

func TestMemoryQuotaRejectsBeforeEnqueue(t *testing.T) {
	s := authServer(t, Config{Quota: &MemoryQuota{RunsPerMinute: 1}})
	h := s.Handler()
	createThread(t, h, "quota")
	w := request(t, h, "POST", "/v1/threads/quota/runs", "", map[string]any{"agent": "tester", "prompt": "one"})
	if w.Code != http.StatusOK {
		t.Fatalf("first: %d %s", w.Code, w.Body)
	}
	w = request(t, h, "POST", "/v1/threads/quota/runs", "", map[string]any{"agent": "tester", "prompt": "two"})
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("second: %d %s", w.Code, w.Body)
	}
}

func TestWebhookTriggerTemplateAndRun(t *testing.T) {
	s := authServer(t, Config{Webhooks: []WebhookTrigger{{ID: "hook", Agent: "tester", Thread: "hook-thread", Template: "payload={{body}}"}}})
	store := s.cfg.Store
	th, err := store.Create(context.Background(), log.Header{ID: "hook-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := th.Close(); err != nil {
		t.Fatal(err)
	}
	w := request(t, s.Handler(), "POST", "/v1/triggers/hook", "", map[string]any{"kind": "deploy"})
	if w.Code != http.StatusAccepted {
		t.Fatalf("trigger: %d %s", w.Code, w.Body)
	}
	var accepted struct{ Run string }
	if err := json.Unmarshal(w.Body.Bytes(), &accepted); err != nil || accepted.Run == "" {
		t.Fatalf("accept %q: %v", w.Body, err)
	}
	run, err := s.WaitRun(context.Background(), accepted.Run)
	if err != nil || run.Status != "done" {
		t.Fatalf("run %#v: %v", run, err)
	}
	h, err := store.Open(context.Background(), "hook-thread", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(entries)
	if !strings.Contains(string(raw), "payload=") || !strings.Contains(string(raw), "deploy") {
		t.Fatalf("prompt not templated: %s", raw)
	}
}

func rpcRoundTrip(t *testing.T, s *Server, input string) map[string]rpcResponse {
	t.Helper()
	var out bytes.Buffer
	if err := s.ServeStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatal(err)
	}
	responses := map[string]rpcResponse{}
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if line == "" {
			continue
		}
		var resp rpcResponse
		if err := json.Unmarshal([]byte(line), &resp); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		var id string
		if err := json.Unmarshal(resp.ID, &id); err == nil {
			responses[id] = resp
		}
	}
	return responses
}

func TestJSONRPCStdioLifecycle(t *testing.T) {
	s := authServer(t, Config{})
	created := rpcRoundTrip(t, s, `{"jsonrpc":"2.0","id":"1","method":"threads.create","params":{"agent":"tester","id":"rpc-thread"}}`+"\n")
	if created["1"].Error != nil {
		t.Fatalf("create error %+v", created["1"].Error)
	}
	responses := rpcRoundTrip(t, s, `{"jsonrpc":"2.0","id":"2","method":"runs.create","params":{"agent":"tester","thread":"rpc-thread","prompt":"hi"}}`+"\n"+
		`{"jsonrpc":"2.0","id":"3","method":"threads.get","params":{"id":"rpc-thread"}}`+"\n")
	for _, id := range []string{"2", "3"} {
		if responses[id].Error != nil {
			t.Fatalf("%s error %+v", id, responses[id].Error)
		}
	}
	raw, _ := json.Marshal(responses["2"].Result)
	if !strings.Contains(string(raw), "hello") {
		t.Fatalf("run result %s", raw)
	}
}

func TestJSONRPCWebSocket(t *testing.T) {
	s := authServer(t, Config{})
	httpServer := httptest.NewServer(s.Handler())
	defer httpServer.Close()
	u := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/rpc"
	ws, _, err := websocket.Dial(context.Background(), u, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close(websocket.StatusNormalClosure, "")
	if err := wsjson.Write(context.Background(), ws, map[string]any{"jsonrpc": "2.0", "id": "1", "method": "agents.list"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		var resp rpcResponse
		if err := wsjson.Read(context.Background(), ws, &resp); err != nil {
			t.Fatal(err)
		}
		if string(resp.ID) == `"1"` {
			if resp.Error != nil || !strings.Contains(fmtSprint(resp.Result), "tester") {
				t.Fatalf("response %+v", resp)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timeout")
		}
	}
}

func fmtSprint(v any) string {
	raw, _ := json.Marshal(v)
	return string(raw)
}

func TestCronTriggerValidation(t *testing.T) {
	if err := (CronTrigger{Schedule: "bad schedule"}).Validate(); err == nil {
		t.Fatal("invalid schedule accepted")
	}
	if err := (CronTrigger{Schedule: "*/5 * * * *"}).Validate(); err != nil {
		t.Fatal(err)
	}
}
