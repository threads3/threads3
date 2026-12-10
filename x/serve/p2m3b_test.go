package serve

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
)

func a2aCall(t *testing.T, h http.Handler, method string, params any) *httptest.ResponseRecorder {
	t.Helper()
	return a2aCallToken(t, h, method, params, "")
}

func a2aCallToken(t *testing.T, h http.Handler, method string, params any, token string) *httptest.ResponseRecorder {
	t.Helper()
	raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	r := httptest.NewRequest("POST", "/v1/a2a/tester/rpc", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("A2A-Version", "1.0")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestA2ASendGetAndListTask(t *testing.T) {
	s, _ := testServer(t, fake.Reply("hello"))
	h := s.Handler()
	w := a2aCall(t, h, "SendMessage", map[string]any{"message": map[string]any{"messageId": "m1", "role": "ROLE_USER", "parts": []map[string]string{{"text": "hi"}}}})
	if w.Code != 200 || !strings.Contains(w.Body.String(), "TASK_STATE_COMPLETED") || !strings.Contains(w.Body.String(), "hello") {
		t.Fatalf("send %d %s", w.Code, w.Body)
	}
	var rpc struct {
		Result struct {
			Task struct{ ID, ContextID string }
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &rpc); err != nil || rpc.Result.Task.ID == "" || rpc.Result.Task.ContextID == "" {
		t.Fatalf("decode %v %s", err, w.Body)
	}
	w = a2aCall(t, h, "GetTask", map[string]any{"id": rpc.Result.Task.ID})
	if !strings.Contains(w.Body.String(), rpc.Result.Task.ID) || !strings.Contains(w.Body.String(), "TASK_STATE_COMPLETED") {
		t.Fatalf("get %s", w.Body)
	}
	w = a2aCall(t, h, "ListTasks", map[string]any{"contextId": rpc.Result.Task.ContextID})
	if !strings.Contains(w.Body.String(), rpc.Result.Task.ID) {
		t.Fatalf("list %s", w.Body)
	}
}

func TestA2AAgentCard(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	r := httptest.NewRequest("GET", "/v1/a2a/tester/agent-card", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"protocolBinding":"JSONRPC"`) || !strings.Contains(w.Body.String(), `"streaming":true`) {
		t.Fatalf("card %d %s", w.Code, w.Body)
	}
}

func TestA2ARejectsNonText(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	w := a2aCall(t, h, "SendMessage", map[string]any{"message": map[string]any{"messageId": "m1", "role": "ROLE_USER", "parts": []map[string]any{{"data": map[string]any{"x": 1}}}}})
	if !strings.Contains(w.Body.String(), "-32005") {
		t.Fatalf("error %s", w.Body)
	}
}

func TestA2AStreaming(t *testing.T) {
	s, _ := testServer(t, fake.Reply("streamed"))
	h := s.Handler()
	w := a2aCall(t, h, "SendStreamingMessage", map[string]any{"message": map[string]any{"messageId": "ms", "role": "ROLE_USER", "parts": []map[string]string{{"text": "hi"}}}})
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content type %q body %s", ct, w.Body)
	}
	if !strings.Contains(w.Body.String(), `"jsonrpc":"2.0"`) || !strings.Contains(w.Body.String(), "TASK_STATE_COMPLETED") {
		t.Fatalf("stream %s", w.Body)
	}
}

func TestA2AReturnImmediatelyAndCancel(t *testing.T) {
	store := log.NewMemory()
	blocked := &blockingAgent{started: make(chan struct{}), release: make(chan struct{})}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return blocked, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { blocked.finish(); s.Close() })
	h := s.Handler()
	w := a2aCall(t, h, "SendMessage", map[string]any{
		"message":       map[string]any{"messageId": "mc", "role": "ROLE_USER", "parts": []map[string]string{{"text": "hi"}}},
		"configuration": map[string]any{"returnImmediately": true},
	})
	if w.Code != 200 || strings.Contains(w.Body.String(), "TASK_STATE_COMPLETED") {
		t.Fatalf("immediate %d %s", w.Code, w.Body)
	}
	var rpc struct {
		Result struct {
			Task struct{ ID, ContextID string }
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &rpc); err != nil || rpc.Result.Task.ID == "" {
		t.Fatalf("decode %v %s", err, w.Body)
	}
	<-blocked.started
	w = a2aCall(t, h, "CancelTask", map[string]any{"id": rpc.Result.Task.ID})
	if !strings.Contains(w.Body.String(), "TASK_STATE_CANCELED") {
		t.Fatalf("cancel %s", w.Body)
	}
}

func TestA2AVersionAndTaskContinuationErrors(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": map[string]any{}})
	r := httptest.NewRequest("POST", "/v1/a2a/tester/rpc", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if !strings.Contains(w.Body.String(), "-32009") {
		t.Fatalf("version %s", w.Body)
	}

	w = a2aCall(t, h, "SendMessage", map[string]any{"message": map[string]any{"messageId": "m1", "role": "ROLE_USER", "parts": []map[string]string{{"text": "hi"}}}})
	var rpc struct {
		Result struct {
			Task struct{ ID, ContextID string }
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &rpc); err != nil {
		t.Fatal(err)
	}
	w = a2aCall(t, h, "SendMessage", map[string]any{"message": map[string]any{"messageId": "m2", "taskId": rpc.Result.Task.ID, "role": "ROLE_USER", "parts": []map[string]string{{"text": "next"}}}})
	if !strings.Contains(w.Body.String(), "-32004") {
		t.Fatalf("continuation %s", w.Body)
	}
}

func TestA2AContextContinuesThread(t *testing.T) {
	s, _ := testServer(t, fake.Reply("one"), fake.Reply("two"))
	h := s.Handler()
	send := func(id, text string) (string, string) {
		w := a2aCall(t, h, "SendMessage", map[string]any{"message": map[string]any{"messageId": id, "role": "ROLE_USER", "parts": []map[string]string{{"text": text}}}})
		var rpc struct {
			Result struct {
				Task struct{ ID, ContextID string }
			}
		}
		if err := json.Unmarshal(w.Body.Bytes(), &rpc); err != nil || rpc.Result.Task.ID == "" {
			t.Fatalf("send %v %s", err, w.Body)
		}
		return rpc.Result.Task.ID, rpc.Result.Task.ContextID
	}
	task1, ctx := send("m1", "first")
	w := a2aCall(t, h, "SendMessage", map[string]any{"message": map[string]any{"messageId": "m2", "contextId": ctx, "role": "ROLE_USER", "parts": []map[string]string{{"text": "second"}}}})
	if !strings.Contains(w.Body.String(), "two") || !strings.Contains(w.Body.String(), `"contextId":"`+ctx+`"`) {
		t.Fatalf("second %s", w.Body)
	}
	var rpc struct {
		Result struct {
			Task struct{ ID, ContextID string }
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &rpc); err != nil || rpc.Result.Task.ID == task1 || rpc.Result.Task.ContextID != ctx {
		t.Fatalf("decode %v %s first=%s ctx=%s", err, w.Body, task1, ctx)
	}
}

func TestA2ATenantIsolation(t *testing.T) {
	s := authServer(t, Config{Auth: BearerAuth(map[string]Principal{
		"alice-token": {Tenant: "tenant", User: "alice", Scopes: []string{ScopeRead, ScopeWrite}},
		"bob-token":   {Tenant: "tenant", User: "bob", Scopes: []string{ScopeRead, ScopeWrite}},
	})})
	h := s.Handler()
	params := func(id, text string) map[string]any {
		return map[string]any{"message": map[string]any{"messageId": id, "role": "ROLE_USER", "parts": []map[string]string{{"text": text}}}}
	}
	wa := a2aCallToken(t, h, "SendMessage", params("ma", "hi"), "alice-token")
	wb := a2aCallToken(t, h, "SendMessage", params("mb", "hi"), "bob-token")
	var ra, rb struct {
		Result struct {
			Task struct{ ID, ContextID string }
		}
	}
	if json.Unmarshal(wa.Body.Bytes(), &ra) != nil || json.Unmarshal(wb.Body.Bytes(), &rb) != nil || ra.Result.Task.ID == "" || rb.Result.Task.ID == "" {
		t.Fatalf("sends alice=%s bob=%s", wa.Body, wb.Body)
	}
	w := a2aCallToken(t, h, "ListTasks", map[string]any{}, "alice-token")
	if !strings.Contains(w.Body.String(), ra.Result.Task.ID) || strings.Contains(w.Body.String(), rb.Result.Task.ID) {
		t.Fatalf("list isolation %s alice=%s bob=%s", w.Body, ra.Result.Task.ID, rb.Result.Task.ID)
	}
	w = a2aCallToken(t, h, "GetTask", map[string]any{"id": rb.Result.Task.ID}, "alice-token")
	if !strings.Contains(w.Body.String(), "-32001") {
		t.Fatalf("cross-user get %s", w.Body)
	}
}

func TestA2AFirstMessageRetryDoesNotRepeatThreadMetadataHook(t *testing.T) {
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("once")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	hookCalls := 0
	s, err := New(Config{Agents: reg, Store: store, Workers: 1, ThreadMetadata: func(context.Context, string, string) (map[string]string, error) {
		hookCalls++
		if hookCalls > 1 {
			return nil, errors.New("duplicate binding reservation")
		}
		return map[string]string{"workdir": "/srv/workspaces/a2a"}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	params := map[string]any{"message": map[string]any{"messageId": "retry-hook", "role": "ROLE_USER", "parts": []map[string]string{{"text": "hi"}}}}
	for range 2 {
		w := a2aCall(t, s.Handler(), "SendMessage", params)
		if !strings.Contains(w.Body.String(), "TASK_STATE_COMPLETED") {
			t.Fatalf("send failed: %s", w.Body)
		}
	}
	// The first retry is idempotent because the deterministic context already
	// exists. Repeating a potentially reserving host hook would make that retry
	// fail even though no new thread or workspace binding is needed.
	if hookCalls != 1 {
		t.Fatalf("metadata hook calls = %d", hookCalls)
	}
}

func TestA2AFirstMessageRetryUsesSameContext(t *testing.T) {
	s, _ := testServer(t, fake.Reply("once"))
	h := s.Handler()
	params := map[string]any{"message": map[string]any{"messageId": "retry-key", "role": "ROLE_USER", "parts": []map[string]string{{"text": "hi"}}}}
	decode := func(w *httptest.ResponseRecorder) (string, string) {
		if !strings.Contains(w.Body.String(), "TASK_STATE_COMPLETED") || !strings.Contains(w.Body.String(), "once") {
			t.Fatalf("send failed: %s", w.Body)
		}
		var rpc struct {
			Result struct {
				Task struct{ ID, ContextID string }
			}
		}
		if err := json.Unmarshal(w.Body.Bytes(), &rpc); err != nil || rpc.Result.Task.ID == "" {
			t.Fatalf("decode %v %s", err, w.Body)
		}
		return rpc.Result.Task.ID, rpc.Result.Task.ContextID
	}
	_, ctx1 := decode(a2aCall(t, h, "SendMessage", params))
	_, ctx2 := decode(a2aCall(t, h, "SendMessage", params))
	if ctx1 != ctx2 {
		t.Fatalf("retry contexts %q != %q", ctx1, ctx2)
	}
}
