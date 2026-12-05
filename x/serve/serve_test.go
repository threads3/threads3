package serve

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
)

func testServer(t *testing.T) (*Server, *agent.Agent) {
	t.Helper()
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, a
}

func post(t *testing.T, h http.Handler, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, _ := json.Marshal(body)
	r := httptest.NewRequest("POST", path, bytes.NewReader(raw))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestRESTRunAndEntries(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	w := post(t, h, "/v1/threads", map[string]string{"agent": "tester", "id": "t1"})
	if w.Code != 201 {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	w = post(t, h, "/v1/threads/t1/runs", map[string]any{"agent": "tester", "prompt": "hi"})
	if w.Code != 200 {
		t.Fatalf("run: %d %s", w.Code, w.Body)
	}
	var run Run
	if err := json.Unmarshal(w.Body.Bytes(), &run); err != nil || run.Status != "done" || run.Result.Text() != "hello" {
		t.Fatalf("run %#v %q: %v", run, w.Body, err)
	}
	r := httptest.NewRequest("GET", "/v1/threads/t1/entries", nil)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "hello") {
		t.Fatalf("entries: %d %s", w.Code, w.Body)
	}
}

func TestSSEReplaysMessagesAfterLastEventID(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	post(t, h, "/v1/threads", map[string]string{"agent": "tester", "id": "t3"})
	post(t, h, "/v1/threads/t3/runs", map[string]any{"agent": "tester", "prompt": "hi"})
	r := httptest.NewRequest("GET", "/v1/threads/t3/entries", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var body struct{ Entries []log.Entry }
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || len(body.Entries) == 0 {
		t.Fatal(err, w.Body)
	}
	raw, _ := json.Marshal(map[string]any{"agent": "tester", "prompt": "again"})
	r = httptest.NewRequest("POST", "/v1/threads/t3/runs?stream=true", bytes.NewReader(raw))
	r.Header.Set("Last-Event-ID", "0")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if !strings.Contains(w.Body.String(), "id: ") || !strings.Contains(w.Body.String(), "event: message") {
		t.Fatalf("replay: %d %s", w.Code, w.Body)
	}
}

func TestSSEStream(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	raw, _ := json.Marshal(map[string]any{"agent": "tester", "prompt": "hi"})
	r := httptest.NewRequest("POST", "/v1/threads/t2/runs?stream=true", bytes.NewReader(raw))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "event: result") || !strings.Contains(w.Body.String(), "hello") {
		t.Fatalf("sse: %d %s", w.Code, w.Body)
	}
}
