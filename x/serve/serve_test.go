package serve

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func testServer(t *testing.T, steps ...fake.Step) (*Server, *agent.Agent) {
	t.Helper()
	store := log.NewMemory()
	if len(steps) == 0 {
		steps = []fake.Step{fake.Reply("hello")}
	}
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(steps...), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	return serverWithAgent(t, store, a), a
}

func serverWithAgent(t *testing.T, store log.Store, a *agent.Agent) *Server {
	t.Helper()
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// terminalRecordingQueue is the smallest honest RunRecordingQueue test double:
// it shares the wrapped queue's tasks but reports every admitted run as a
// terminal infrastructure failure. Protocol admission tests can therefore
// distinguish "the request reached shared queue admission" from the unrelated
// absence of a real external worker without starting a second server process.
type terminalRecordingQueue struct {
	Queue
}

func (q terminalRecordingQueue) Run(_ context.Context, runID string) (*Run, error) {
	if runID == "" {
		return nil, errNotFound("run")
	}
	return &Run{ID: runID, Status: "failed", Error: "test recording queue has no executor"}, nil
}

// mutableRecordingQueue models the small part of a shared SQL queue needed
// by remote-task lifecycle tests: admission publishes a queued row, direct row
// lookup remains possible after registry revocation, and cancellation updates
// that shared row without requiring a local factory for the remote agent.
type mutableRecordingQueue struct {
	Queue
	mu       sync.Mutex
	tasks    map[string]Task
	statuses map[string]string
}

func newMutableRecordingQueue() *mutableRecordingQueue {
	return &mutableRecordingQueue{Queue: NewMemoryQueue(8), tasks: map[string]Task{}, statuses: map[string]string{}}
}

func (q *mutableRecordingQueue) Enqueue(ctx context.Context, task Task) error {
	if err := q.Queue.Enqueue(ctx, task); err != nil {
		return err
	}
	q.mu.Lock()
	q.tasks[task.ID] = task
	q.statuses[task.ID] = "queued"
	q.mu.Unlock()
	return nil
}

func (q *mutableRecordingQueue) Run(_ context.Context, runID string) (*Run, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	task, ok := q.tasks[runID]
	if !ok {
		return nil, errNotFound("run")
	}
	return &Run{ID: runID, Agent: task.Agent, Thread: task.Thread, Status: q.statuses[runID]}, nil
}

func (q *mutableRecordingQueue) CancelTask(_ context.Context, runID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.tasks[runID]; !ok {
		return errNotFound("run")
	}
	if !terminalRun(q.statuses[runID]) {
		q.statuses[runID] = "cancelled"
	}
	return nil
}

func remoteAdmissionTestServer(t *testing.T) *Server {
	t.Helper()
	reg := NewRegistry()
	if err := reg.RegisterRemote(AgentInfo{Name: "remote-task", Placement: "worker-domain-remote"}); err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{
		Agents:         reg,
		Store:          log.NewMemory(),
		Queue:          terminalRecordingQueue{Queue: NewMemoryQueue(8)},
		DisableWorkers: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func post(t *testing.T, h http.Handler, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, _ := json.Marshal(body)
	r := httptest.NewRequest("POST", path, bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestDisableWorkersLeavesBackgroundRunQueued(t *testing.T) {
	store := log.NewMemory()
	model := fake.Script(fake.Reply("hello"))
	a, err := agent.New(agent.Config{Name: "tester", Model: model, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: reg, Store: store, Queue: NewMemoryQueue(1), DisableWorkers: true})
	if err != nil {
		t.Fatal(err)
	}
	h, err := store.Create(t.Context(), log.Header{ID: "disabled-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	runID, err := s.EnqueueRun(t.Context(), "tester", "disabled-thread", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	// A control-plane-only process must not secretly keep the historical
	// default consumers alive. Give any wrongly started worker ample time to
	// consume the memory queue before asserting that the model was untouched;
	// the fake model would otherwise complete this run almost immediately.
	time.Sleep(50 * time.Millisecond)
	if got := len(model.Requests()); got != 0 {
		t.Fatalf("disabled workers made %d model requests", got)
	}
	run, err := s.Run(t.Context(), "disabled-thread", runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "queued" {
		t.Fatalf("run status %q, want queued", run.Status)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDisableWorkersRequiresExplicitQueue(t *testing.T) {
	// Without an injected queue the server would create a private memory queue
	// that no other process or embedding host could drain. Admitting background
	// work there would be a guaranteed stranded success response, so this
	// configuration must fail at construction instead of at the first client
	// timeout.
	if _, err := New(Config{DisableWorkers: true}); err == nil {
		t.Fatal("DisableWorkers accepted an omitted queue")
	}
}

func TestDisableWorkersRejectsContradictoryWorkerCount(t *testing.T) {
	for _, workers := range []int{-1, 1} {
		if _, err := New(Config{Queue: NewMemoryQueue(1), DisableWorkers: true, Workers: workers}); err == nil {
			t.Fatalf("Workers=%d unexpectedly accepted with DisableWorkers", workers)
		}
	}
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

func TestCreateThreadAddsHostBindingMetadata(t *testing.T) {
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	hookErr := errors.New("binding lookup failed")
	var calls []string
	s, err := New(Config{Agents: reg, Store: store, Workers: 1, ThreadMetadata: func(_ context.Context, agentName, threadID string) (map[string]string, error) {
		calls = append(calls, agentName+"\x00"+threadID)
		if threadID == "rejected" {
			return nil, hookErr
		}
		// Include a forged agent key deliberately: thread admission depends on
		// the registered name, so the server must reserve and rewrite that key
		// even when the trusted host hook accidentally supplies it.
		return map[string]string{"workdir": "/srv/workspaces/one", "agent": "forged"}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := s.Handler()
	w := post(t, h, "/v1/threads", map[string]string{"agent": "tester", "id": "bound"})
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	info, err := store.Stat(t.Context(), "bound")
	if err != nil {
		t.Fatal(err)
	}
	if info.Header.Meta["workdir"] != "/srv/workspaces/one" || info.Header.Meta["agent"] != "tester" {
		t.Fatalf("metadata %+v", info.Header.Meta)
	}
	// A hook failure is a creation failure, not a partially usable untagged
	// thread. This matters because workspace-bound agents intentionally fail
	// closed when the binding metadata is absent.
	w = post(t, h, "/v1/threads", map[string]string{"agent": "tester", "id": "rejected"})
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("rejected create: %d %s", w.Code, w.Body)
	}
	if _, err := store.Stat(t.Context(), "rejected"); !errors.Is(err, log.ErrNotFound) {
		t.Fatalf("rejected thread stat err %v", err)
	}
	want := []string{"tester\x00bound", "tester\x00rejected"}
	if len(calls) != len(want) || calls[0] != want[0] || calls[1] != want[1] {
		t.Fatalf("hook calls %q", calls)
	}
}

func readSSEBlock(t *testing.T, reader *bufio.Reader) string {
	t.Helper()
	var block strings.Builder
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE block: %v", err)
		}
		if line == "\n" || line == "\r\n" {
			return block.String()
		}
		block.WriteString(line)
	}
}

func readSSEEntryBlock(t *testing.T, reader *bufio.Reader) string {
	t.Helper()
	for {
		block := readSSEBlock(t, reader)
		if strings.Contains(block, "event: entry\n") {
			return block
		}
	}
}

func appendStreamMessage(t *testing.T, store log.Store, thread, text string) {
	t.Helper()
	h, err := store.Open(t.Context(), thread, log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	entry := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
	if _, err := h.Append(t.Context(), entry); err != nil {
		h.Close()
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
}

type rangeSpyStore struct {
	log.Store
	opens atomic.Int64
	reads atomic.Int64
}

func (s *rangeSpyStore) Open(ctx context.Context, id string, access log.Access) (log.Handle, error) {
	s.opens.Add(1)
	return s.Store.Open(ctx, id, access)
}

func (s *rangeSpyStore) ReadEntries(ctx context.Context, id string, from int64, n int) ([]log.Entry, error) {
	s.reads.Add(1)
	return s.Store.(log.RangeReader).ReadEntries(ctx, id, from, n)
}

// TestEntriesStreamUsesRangeReader pins the memory/service scaling contract:
// when the store exposes ranged reads, a long-lived follower must not open a
// handle that materializes and retains the whole thread for that subscriber.
func TestEntriesStreamUsesRangeReader(t *testing.T) {
	base := log.NewMemory()
	spy := &rangeSpyStore{Store: base}
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: spy})
	if err != nil {
		t.Fatal(err)
	}
	s := serverWithAgent(t, spy, a)
	thread := "stream-ranged"
	h, err := base.Create(t.Context(), log.Header{ID: thread})
	if err != nil {
		t.Fatal(err)
	}
	entry := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "ranged-entry"}}})
	if _, err := h.Append(t.Context(), entry); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", server.URL+"/v1/threads/"+thread+"/entries/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if block := readSSEEntryBlock(t, bufio.NewReader(resp.Body)); !strings.Contains(block, "ranged-entry") {
		t.Fatalf("ranged stream block %q", block)
	}
	cancel()
	if spy.reads.Load() == 0 {
		t.Fatal("entries stream did not use the store's ranged reader")
	}
	if got := spy.opens.Load(); got != 0 {
		t.Fatalf("entries stream opened %d whole-log handles", got)
	}
}

// TestEntriesStreamThreadExistencePreflight pins the pre-header distinction
// the ranged path must preserve: a missing thread is still an HTTP 404, while
// an existing but empty thread is a valid live stream.
func TestEntriesStreamThreadExistencePreflight(t *testing.T) {
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	s := serverWithAgent(t, store, a)
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	resp, err := server.Client().Get(server.URL + "/v1/threads/missing/entries/stream")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing ranged thread status %d", resp.StatusCode)
	}
	h, err := store.Create(t.Context(), log.Header{ID: "empty-stream-thread"})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", server.URL+"/v1/threads/empty-stream-thread/entries/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty ranged thread status %d", resp.StatusCode)
	}
	cancel()
}

// TestEntriesStreamHandleFallback keeps coverage for stores that do not
// implement RangeReader. JSONL is the built-in example: the stream must still
// follow the same durable log through the portable read-only handle path.
func TestEntriesStreamHandleFallback(t *testing.T) {
	store := log.NewJSONL(t.TempDir())
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	s := serverWithAgent(t, store, a)
	thread := "stream-handle-fallback"
	h, err := store.Create(t.Context(), log.Header{ID: thread})
	if err != nil {
		t.Fatal(err)
	}
	entry := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "handle-entry"}}})
	if _, err := h.Append(t.Context(), entry); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", server.URL+"/v1/threads/"+thread+"/entries/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	reader := bufio.NewReader(resp.Body)
	if block := readSSEEntryBlock(t, reader); !strings.Contains(block, "handle-entry") {
		t.Fatalf("handle fallback stream block %q", block)
	}
	writer, err := store.Open(t.Context(), thread, log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	follow := log.Message.MustNew(schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "handle-follow"}}})
	if _, err := writer.Append(t.Context(), follow); err != nil {
		writer.Close()
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if block := readSSEEntryBlock(t, reader); !strings.Contains(block, "handle-follow") {
		t.Fatalf("handle fallback follow block %q", block)
	}
	cancel()
}

// TestEntriesStreamReplaysAndFollowsIndependentAppends covers the operational
// difference from invocation SSE: this stream follows the durable thread log,
// so an append made outside any request-bound run still reaches the client.
func TestEntriesStreamReplaysAndFollowsIndependentAppends(t *testing.T) {
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	s := serverWithAgent(t, store, a)
	thread := "stream-follow"
	h, err := store.Create(t.Context(), log.Header{ID: thread})
	if err != nil {
		t.Fatal(err)
	}
	first := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "first"}}})
	if _, err := h.Append(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(s.Handler())
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", server.URL+"/v1/threads/"+thread+"/entries/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 4 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("entries stream status/content-type %d %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	reader := bufio.NewReader(resp.Body)
	block := readSSEEntryBlock(t, reader)
	if !strings.Contains(block, "id: 0\n") || !strings.Contains(block, "first") {
		t.Fatalf("initial stream block %q", block)
	}

	appendStreamMessage(t, store, thread, "second")
	block = readSSEEntryBlock(t, reader)
	if !strings.Contains(block, "id: 1\n") || !strings.Contains(block, "second") {
		t.Fatalf("follow stream block %q", block)
	}
	cancel()
}

// TestEntriesStreamHonorsLastEventID pins the standard SSE cursor conversion:
// the header names the last entry the client already has, so replay starts at
// the next contiguous log offset rather than repeating that entry.
func TestEntriesStreamHonorsLastEventID(t *testing.T) {
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	s := serverWithAgent(t, store, a)
	thread := "stream-cursor"
	h, err := store.Create(t.Context(), log.Header{ID: thread})
	if err != nil {
		t.Fatal(err)
	}
	first := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "already-seen"}}})
	if _, err := h.Append(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	appendStreamMessage(t, store, thread, "next-entry")
	server := httptest.NewServer(s.Handler())
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", server.URL+"/v1/threads/"+thread+"/entries/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Last-Event-ID", "0")
	client := &http.Client{Timeout: 4 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("entries stream status %d", resp.StatusCode)
	}
	block := readSSEEntryBlock(t, bufio.NewReader(resp.Body))
	if strings.Contains(block, "already-seen") || !strings.Contains(block, "id: 1\n") || !strings.Contains(block, "next-entry") {
		t.Fatalf("cursor replay block %q", block)
	}
	cancel()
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
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Last-Event-ID", "0")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if !strings.Contains(w.Body.String(), "id: ") || !strings.Contains(w.Body.String(), "event: message") {
		t.Fatalf("replay: %d %s", w.Code, w.Body)
	}
}

func TestEntriesStreamRejectsHEAD(t *testing.T) {
	s, _ := testServer(t)
	r := httptest.NewRequest("HEAD", "/v1/threads/t/entries/stream", nil)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusMethodNotAllowed || w.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("HEAD status %d allow %q body %s", w.Code, w.Header().Get("Allow"), w.Body)
	}
}

func TestEntriesStreamRejectsInvalidCursors(t *testing.T) {
	s, _ := testServer(t)
	for _, tc := range []struct {
		name  string
		query string
		last  string
	}{
		{name: "negative from", query: "?from=-1"},
		{name: "non-numeric from", query: "?from=not-a-number"},
		{name: "negative Last-Event-ID", last: "-1"},
		{name: "non-numeric Last-Event-ID", last: "not-a-number"},
		// The SSE header is converted to the next offset. MaxInt64 is therefore
		// invalid even though it parses: incrementing it would wrap negative and
		// silently replay the beginning of the log.
		{name: "overflowing Last-Event-ID", last: "9223372036854775807"},
	} {
		r := httptest.NewRequest("GET", "/v1/threads/t/entries/stream"+tc.query, nil)
		if tc.last != "" {
			r.Header.Set("Last-Event-ID", tc.last)
		}
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s status %d body %s", tc.name, w.Code, w.Body)
		}
	}
}

func TestSSEStream(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	post(t, h, "/v1/threads", map[string]string{"agent": "tester", "id": "t2"})
	raw, _ := json.Marshal(map[string]any{"agent": "tester", "prompt": "hi"})
	r := httptest.NewRequest("POST", "/v1/threads/t2/runs?stream=true", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "event: result") || !strings.Contains(w.Body.String(), "hello") {
		t.Fatalf("sse: %d %s", w.Code, w.Body)
	}
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func createThread(t *testing.T, h http.Handler, id string) {
	t.Helper()
	w := post(t, h, "/v1/threads", map[string]string{"agent": "tester", "id": id})
	if w.Code != 201 {
		t.Fatalf("create %s: %d %s", id, w.Code, w.Body)
	}
}

func TestBackgroundRunLifecycle(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	createThread(t, h, "bg")
	w := post(t, h, "/v1/threads/bg/runs?background=true", map[string]any{"agent": "tester", "prompt": "hi"})
	if w.Code != 202 {
		t.Fatalf("enqueue: %d %s", w.Code, w.Body)
	}
	var accepted struct{ Run string }
	if err := json.Unmarshal(w.Body.Bytes(), &accepted); err != nil || accepted.Run == "" {
		t.Fatalf("accepted %q: %v", w.Body, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		w = get(t, h, "/v1/threads/bg/runs/"+accepted.Run)
		if w.Code != 200 {
			t.Fatalf("state: %d %s", w.Code, w.Body)
		}
		var run Run
		if err := json.Unmarshal(w.Body.Bytes(), &run); err != nil {
			t.Fatal(err)
		}
		if run.Status == "done" {
			if run.Result == nil || run.Result.Text() != "hello" {
				t.Fatalf("done result %+v", run)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("run did not finish: %+v", run)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRunValidationAndThreadAgentBinding(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	createThread(t, h, "owner")
	for _, tc := range []struct {
		name string
		path string
		body map[string]any
		code int
	}{
		{"missing thread", "/v1/threads/missing/runs", map[string]any{"prompt": "hi"}, 404},
		{"empty input", "/v1/threads/owner/runs", map[string]any{}, 400},
		{"ambiguous input", "/v1/threads/owner/runs", map[string]any{"prompt": "hi", "messages": []schema.Message{{Role: schema.RoleUser}}}, 400},
		{"wrong agent", "/v1/threads/owner/runs", map[string]any{"agent": "other", "prompt": "hi"}, 409},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := post(t, h, tc.path, tc.body)
			if w.Code != tc.code {
				t.Fatalf("%d %s, want %d", w.Code, w.Body, tc.code)
			}
		})
	}
	w := post(t, h, "/v1/threads/owner/runs", map[string]any{"prompt": "hi"})
	if w.Code != 200 {
		t.Fatalf("metadata agent inference: %d %s", w.Code, w.Body)
	}
}

func TestEntriesPaginationAndForkMetadata(t *testing.T) {
	s, _ := testServer(t)
	h := s.Handler()
	createThread(t, h, "src")
	post(t, h, "/v1/threads/src/runs", map[string]any{"prompt": "hi"})
	base := get(t, h, "/v1/threads/src/entries")
	var all struct{ Entries []log.Entry }
	if err := json.Unmarshal(base.Body.Bytes(), &all); err != nil || len(all.Entries) < 2 {
		t.Fatalf("entries %q: %v", base.Body, err)
	}
	w := get(t, h, "/v1/threads/src/entries?from=1&limit=1")
	var page struct{ Entries []log.Entry }
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || len(page.Entries) != 1 || page.Entries[0].Seq != all.Entries[1].Seq {
		t.Fatalf("page %q all=%d: %v", w.Body, len(all.Entries), err)
	}
	w = post(t, h, "/v1/threads/src/fork", map[string]string{"id": "child"})
	if w.Code != 201 {
		t.Fatalf("fork: %d %s", w.Code, w.Body)
	}
	w = get(t, h, "/v1/threads/child")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"parent":"src"`) || !strings.Contains(w.Body.String(), `"agent":"tester"`) {
		t.Fatalf("child metadata: %d %s", w.Code, w.Body)
	}
}

func TestApprovalPauseAndResumeThroughREST(t *testing.T) {
	s, calls := approvalTestServer(t)
	h := s.Handler()
	run := startApprovalPause(t, h, "approval")
	if calls.Load() != 0 {
		t.Fatalf("tool ran before approval: calls=%d", calls.Load())
	}
	w := get(t, h, "/v1/threads/approval")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"status":"paused"`) || !strings.Contains(w.Body.String(), run.Result.Pending[0].Key) {
		t.Fatalf("paused thread projection: %d %s", w.Code, w.Body)
	}
	w = post(t, h, "/v1/threads/approval/resume", map[string]any{"answers": map[string]any{run.Result.Pending[0].Key: true}})
	if w.Code != 200 {
		t.Fatalf("resume: %d %s", w.Code, w.Body)
	}
	var res agent.Result
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if res.Text() != "done" || calls.Load() != 1 {
		t.Fatalf("resumed %+v calls=%d", res, calls.Load())
	}
	w = get(t, h, "/v1/threads/approval")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"status":"ready"`) {
		t.Fatalf("ready thread projection: %d %s", w.Code, w.Body)
	}
}

func approvalTestServer(t *testing.T) (*Server, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("approved answer", false), nil
		})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{
		Name:       "tester",
		Model:      fake.Script(fake.CallID("c1", "lookup", `{}`), fake.Reply("done")),
		Store:      store,
		Tools:      []tool.Tool{lookup},
		Middleware: []agent.Middleware{agent.RequireApproval("lookup")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return serverWithAgent(t, store, a), &calls
}

func startApprovalPause(t *testing.T, h http.Handler, thread string) Run {
	t.Helper()
	createThread(t, h, thread)
	w := post(t, h, "/v1/threads/"+thread+"/runs", map[string]any{"prompt": "look"})
	if w.Code != 200 {
		t.Fatalf("run: %d %s", w.Code, w.Body)
	}
	var run Run
	if err := json.Unmarshal(w.Body.Bytes(), &run); err != nil {
		t.Fatal(err)
	}
	if run.Status != "paused" || run.Result == nil || len(run.Result.Pending) != 1 {
		t.Fatalf("pending result %+v", run)
	}
	return run
}

func waitForRunStatus(t *testing.T, h http.Handler, thread, runID, want string) Run {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		w := get(t, h, "/v1/threads/"+thread+"/runs/"+runID)
		if w.Code != 200 {
			t.Fatalf("run state: %d %s", w.Code, w.Body)
		}
		var run Run
		if err := json.Unmarshal(w.Body.Bytes(), &run); err != nil {
			t.Fatal(err)
		}
		if run.Status == want {
			return run
		}
		if terminalRun(run.Status) && run.Status != want {
			t.Fatalf("run reached %+v, want %s", run, want)
		}
		if time.Now().After(deadline) {
			t.Fatalf("run did not reach %s: %+v", want, run)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestApprovalResumeThroughRESTBackground(t *testing.T) {
	s, calls := approvalTestServer(t)
	h := s.Handler()
	initial := startApprovalPause(t, h, "approval-bg")
	key := initial.Result.Pending[0].Key

	w := post(t, h, "/v1/threads/approval-bg/resume?background=true", map[string]any{"answers": map[string]any{key: true}})
	if w.Code != 202 {
		t.Fatalf("background resume: %d %s", w.Code, w.Body)
	}
	var accepted struct{ Run string }
	if err := json.Unmarshal(w.Body.Bytes(), &accepted); err != nil || accepted.Run == "" {
		t.Fatalf("accepted %q: %v", w.Body, err)
	}
	run := waitForRunStatus(t, h, "approval-bg", accepted.Run, "done")
	if run.Result == nil || run.Result.Text() != "done" || calls.Load() != 1 {
		t.Fatalf("background result %+v calls=%d", run, calls.Load())
	}
}

func TestApprovalBackgroundResumeValidatesBeforeQueueing(t *testing.T) {
	s, calls := approvalTestServer(t)
	h := s.Handler()
	initial := startApprovalPause(t, h, "approval-invalid")
	key := initial.Result.Pending[0].Key
	w := post(t, h, "/v1/threads/approval-invalid/resume?background=true", map[string]any{"answers": map[string]any{key: "yes"}})
	if w.Code != 400 {
		t.Fatalf("invalid background resume: %d %s", w.Code, w.Body)
	}
	if calls.Load() != 0 {
		t.Fatalf("invalid resume executed tool calls=%d", calls.Load())
	}
}

func TestApprovalBackgroundResumeRejectsStreamConflict(t *testing.T) {
	s, _ := approvalTestServer(t)
	h := s.Handler()
	initial := startApprovalPause(t, h, "approval-conflict")
	key := initial.Result.Pending[0].Key
	w := post(t, h, "/v1/threads/approval-conflict/resume?background=true&stream=true", map[string]any{"answers": map[string]any{key: true}})
	if w.Code != 400 {
		t.Fatalf("conflicting resume mode: %d %s", w.Code, w.Body)
	}
}

func TestApprovalBackgroundResumeCanContinueWrittenAnswers(t *testing.T) {
	s, calls := approvalTestServer(t)
	h := s.Handler()
	initial := startApprovalPause(t, h, "approval-continue")
	key := initial.Result.Pending[0].Key
	// Simulate the outcome-unknown window after a synchronous/queued worker
	// flushed the answer but stopped before the continuation completed. The
	// background retry needs no replacement prompt and no duplicate answer.
	if err := durable.Resume(t.Context(), s.cfg.Store, "approval-continue", map[string]any{key: true}); err != nil {
		t.Fatal(err)
	}
	w := post(t, h, "/v1/threads/approval-continue/resume?background=true", map[string]any{"answers": map[string]any{}})
	if w.Code != 202 {
		t.Fatalf("continuation resume: %d %s", w.Code, w.Body)
	}
	var accepted struct{ Run string }
	if err := json.Unmarshal(w.Body.Bytes(), &accepted); err != nil || accepted.Run == "" {
		t.Fatalf("accepted %q: %v", w.Body, err)
	}
	run := waitForRunStatus(t, h, "approval-continue", accepted.Run, "done")
	if run.Result == nil || run.Result.Text() != "done" || calls.Load() != 1 {
		t.Fatalf("continuation result %+v calls=%d", run, calls.Load())
	}
}

type blockingAgent struct {
	started     chan struct{}
	release     chan struct{}
	invoked     atomic.Int32
	startOnce   atomic.Bool
	releaseOnce sync.Once
	// cancelErr optionally replaces context.Canceled as the error observed when
	// the invocation context ends. Cancellation regression tests use this to
	// model streaming transports that surface the same operator cancellation as
	// a provider EOF or network protocol error.
	cancelErr error
}

func (a *blockingAgent) finish() { a.releaseOnce.Do(func() { close(a.release) }) }

func (a *blockingAgent) Invoke(ctx context.Context, thread string, in agent.Input) (*agent.Result, error) {
	a.invoked.Add(1)
	if a.startOnce.CompareAndSwap(false, true) {
		close(a.started)
	}
	select {
	case <-a.release:
		return &agent.Result{Thread: thread, Status: agent.StatusReady}, nil
	case <-ctx.Done():
		if a.cancelErr != nil {
			return nil, a.cancelErr
		}
		return nil, ctx.Err()
	}
}

func (a *blockingAgent) Stream(context.Context, string, agent.Input) iter.Seq2[agent.Event, error] {
	return func(func(agent.Event, error) bool) {}
}
func (a *blockingAgent) StreamFrom(context.Context, string, agent.Input, int64) iter.Seq2[agent.Event, error] {
	return func(func(agent.Event, error) bool) {}
}
func (a *blockingAgent) Resume(context.Context, string, map[string]any) (*agent.Result, error) {
	return nil, context.Canceled
}
func (a *blockingAgent) ResumeStream(context.Context, string, map[string]any) iter.Seq2[agent.Event, error] {
	return func(func(agent.Event, error) bool) {}
}
func (a *blockingAgent) ResumeStreamFrom(context.Context, string, map[string]any, int64) iter.Seq2[agent.Event, error] {
	return func(func(agent.Event, error) bool) {}
}
func (a *blockingAgent) Reconcile(context.Context, string, string, durable.Verdict) (*agent.Result, error) {
	return nil, context.Canceled
}
func (a *blockingAgent) Steer(context.Context, string, ...schema.Message) error { return nil }

type fullRunReloadQueue struct {
	*MemoryQueue
	summaries []RunSummary
}

func (q *fullRunReloadQueue) Run(context.Context, string) (*Run, error) {
	return nil, errors.New("full run result reloaded")
}

func (q *fullRunReloadQueue) Runs(context.Context, string) ([]RunSummary, error) {
	return append([]RunSummary(nil), q.summaries...), nil
}

type gatedAdmissionQueue struct {
	entered   chan struct{}
	release   chan struct{}
	closed    chan struct{}
	once      sync.Once
	closeOnce sync.Once
	mu        sync.Mutex
	tasks     map[string]Task
}

func newGatedAdmissionQueue() *gatedAdmissionQueue {
	return &gatedAdmissionQueue{entered: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{}), tasks: map[string]Task{}}
}

func (q *gatedAdmissionQueue) Enqueue(ctx context.Context, task Task) error {
	q.once.Do(func() { close(q.entered) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-q.release:
	}
	q.mu.Lock()
	q.tasks[task.ID] = task
	q.mu.Unlock()
	return nil
}

func (q *gatedAdmissionQueue) Dequeue(ctx context.Context) (Lease, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-q.closed:
		return nil, ErrQueueClosed
	}
}

func (q *gatedAdmissionQueue) Close() error {
	q.closeOnce.Do(func() { close(q.closed) })
	return nil
}

func (q *gatedAdmissionQueue) CancelTask(_ context.Context, id string) error {
	q.mu.Lock()
	delete(q.tasks, id)
	q.mu.Unlock()
	return nil
}

func (q *gatedAdmissionQueue) Run(_ context.Context, id string) (*Run, error) {
	q.mu.Lock()
	task, ok := q.tasks[id]
	q.mu.Unlock()
	if !ok {
		return nil, errNotFound("run")
	}
	return &Run{ID: task.ID, Agent: task.Agent, Thread: task.Thread, Status: "queued"}, nil
}

func (q *gatedAdmissionQueue) Runs(_ context.Context, thread string) ([]RunSummary, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := []RunSummary{}
	for _, task := range q.tasks {
		if task.Thread == thread {
			out = append(out, RunSummary{ID: task.ID, Agent: task.Agent, Thread: task.Thread, Status: "queued"})
		}
	}
	return out, nil
}

// TestRunsListsQueuedRunBeforeThreadCreation reproduces webhook-style intake:
// the queue can legitimately hold the first invocation for a thread whose log
// is created only when Invoke starts. The operational run collection must
// expose that queued row so an operator can cancel it before execution.
func TestRunsListsQueuedRunBeforeThreadCreation(t *testing.T) {
	store := log.NewMemory()
	blocker := &blockingAgent{started: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(blocker.finish)
	registry := NewRegistry()
	registry.Register("tester", func(context.Context) (Agent, error) { return blocker, nil })
	s, err := New(Config{Agents: registry, Store: store, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if _, err := s.EnqueueRun(t.Context(), "tester", "busy-thread", agent.Prompt("busy")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocker.started:
	case <-time.After(time.Second):
		t.Fatal("first run did not start")
	}
	runID, err := s.EnqueueRun(t.Context(), "tester", "uncreated-thread", agent.Prompt("first"))
	if err != nil {
		t.Fatal(err)
	}
	runs, err := s.Runs(t.Context(), "uncreated-thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].ID != runID || runs[0].Status != "queued" {
		t.Fatalf("queued uncreated-thread runs %+v, want %q", runs, runID)
	}
}

// TestRunsForAgentListsWorkspaceRunsAcrossThreads reproduces the destructive
// workspace guard case: queued work may not have a thread log yet, but it still
// belongs to the workspace agent and must be discoverable before rollback.
func TestRunsForAgentListsWorkspaceRunsAcrossThreads(t *testing.T) {
	store := log.NewMemory()
	blocker := &blockingAgent{started: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(blocker.finish)
	registry := NewRegistry()
	registry.Register("tester", func(context.Context) (Agent, error) { return blocker, nil })
	registry.Register("other", func(context.Context) (Agent, error) { return blocker, nil })
	s, err := New(Config{Agents: registry, Store: store, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	first, err := s.EnqueueRun(t.Context(), "tester", "running-thread", agent.Prompt("first"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocker.started:
	case <-time.After(time.Second):
		t.Fatal("first run did not start")
	}
	queued, err := s.EnqueueRun(t.Context(), "tester", "queue-only-thread", agent.Prompt("queued"))
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.EnqueueRun(t.Context(), "other", "other-agent-thread", agent.Prompt("other"))
	if err != nil {
		t.Fatal(err)
	}
	runs, err := s.RunsForAgent(t.Context(), "tester")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	for _, run := range runs {
		seen[run.ID] = run.Status
		if run.ID == other {
			t.Fatalf("agent filter leaked other agent run: %+v", runs)
		}
	}
	if seen[first] != "running" || seen[queued] != "queued" || len(runs) != 2 {
		t.Fatalf("agent runs %+v, want running %q and queued %q", runs, first, queued)
	}
}

// TestDistributedRunHiddenUntilQueueAdmission reproduces the publication race
// in durable queue admission: a run visible while Enqueue is still pending can
// be cancelled before its SQL row exists, after which another worker may lease
// the admitted row. Clients must not be able to target the run until queue
// admission has committed.
func TestDistributedRunHiddenUntilQueueAdmission(t *testing.T) {
	store := log.NewMemory()
	h, err := store.Create(t.Context(), log.Header{ID: "admission-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	q := newGatedAdmissionQueue()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry()
	registry.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	s, err := New(Config{Agents: registry, Store: store, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	type enqueueResult struct {
		id  string
		err error
	}
	enqueued := make(chan enqueueResult, 1)
	go func() {
		id, err := s.EnqueueRun(t.Context(), "tester", "admission-thread", agent.Prompt("hello"))
		enqueued <- enqueueResult{id: id, err: err}
	}()
	select {
	case <-q.entered:
	case <-time.After(time.Second):
		t.Fatal("queue admission did not start")
	}
	runs, err := s.Runs(t.Context(), "admission-thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("unadmitted run was visible: %+v", runs)
	}
	close(q.release)
	result := <-enqueued
	if result.err != nil {
		t.Fatal(result.err)
	}
	runs, err = s.Runs(t.Context(), "admission-thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].ID != result.id {
		t.Fatalf("admitted runs %+v, want %q", runs, result.id)
	}
}

// TestRunsDoesNotReloadFullResults reproduces a restarted SQL worker listing
// terminal runs whose stored results contain the whole model-visible
// conversation. The summary rows already contain every field the listing
// promises; resolving them through Run would repeatedly decode those large
// transcripts for no semantic benefit.
func TestRunsDoesNotReloadFullResults(t *testing.T) {
	store := log.NewMemory()
	h, err := store.Create(t.Context(), log.Header{ID: "summary-thread", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	q := &fullRunReloadQueue{MemoryQueue: NewMemoryQueue(1), summaries: []RunSummary{{ID: "shared-run", Agent: "tester", Thread: "summary-thread", Status: "done"}}}
	s, err := New(Config{Agents: NewRegistry(), Store: store, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	runs, err := s.Runs(t.Context(), "summary-thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].ID != "shared-run" || runs[0].Status != "done" {
		t.Fatalf("summary runs %+v", runs)
	}
}

func TestRESTListsRunsForOneThread(t *testing.T) {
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
	createThread(t, h, "list-thread")
	createThread(t, h, "other-thread")
	enqueue := func(thread string) string {
		t.Helper()
		w := post(t, h, "/v1/threads/"+thread+"/runs?background=true", map[string]any{"prompt": "work"})
		if w.Code != 202 {
			t.Fatalf("enqueue %s: %d %s", thread, w.Code, w.Body)
		}
		var admitted struct{ Run string }
		if err := json.Unmarshal(w.Body.Bytes(), &admitted); err != nil || admitted.Run == "" {
			t.Fatalf("admission %s: %s err=%v", thread, w.Body.Bytes(), err)
		}
		return admitted.Run
	}
	running := enqueue("list-thread")
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("first run did not start")
	}
	queued := enqueue("list-thread")
	other := enqueue("other-thread")

	runsFor := func(thread string) []RunSummary {
		t.Helper()
		w := get(t, h, "/v1/threads/"+thread+"/runs")
		if w.Code != 200 {
			t.Fatalf("list %s: %d %s", thread, w.Code, w.Body)
		}
		var body struct {
			Runs []RunSummary `json:"runs"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body.Runs
	}
	runs := runsFor("list-thread")
	if len(runs) != 2 || runs[0].ID != running || runs[0].Status != "running" || runs[1].ID != queued || runs[1].Status != "queued" {
		t.Fatalf("listed runs %+v, want running %q then queued %q", runs, running, queued)
	}
	for _, run := range runs {
		if run.ID == other {
			t.Fatalf("list leaked another thread: %+v", runs)
		}
	}
	others := runsFor("other-thread")
	if len(others) != 1 || others[0].ID != other {
		t.Fatalf("other thread runs %+v, want only %q", others, other)
	}
}

func TestCancelQueuedRunDoesNotExecute(t *testing.T) {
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
	createThread(t, h, "busy")
	createThread(t, h, "queued")
	w := post(t, h, "/v1/threads/busy/runs?background=true", map[string]any{"prompt": "first"})
	if w.Code != 202 {
		t.Fatalf("first enqueue: %d %s", w.Code, w.Body)
	}
	var first struct{ Run string }
	if err := json.Unmarshal(w.Body.Bytes(), &first); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("first run did not start")
	}
	w = post(t, h, "/v1/threads/queued/runs?background=true", map[string]any{"prompt": "second"})
	if w.Code != 202 {
		t.Fatalf("second enqueue: %d %s", w.Code, w.Body)
	}
	var second struct{ Run string }
	if err := json.Unmarshal(w.Body.Bytes(), &second); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("DELETE", "/v1/threads/queued/runs/"+second.Run, nil)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 204 {
		t.Fatalf("cancel: %d %s", w.Code, w.Body)
	}
	blocked.finish()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if blocked.invoked.Load() == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if blocked.invoked.Load() != 1 {
		t.Fatalf("cancelled queued run executed: invoked=%d", blocked.invoked.Load())
	}
	run, err := s.Run(t.Context(), "queued", second.Run)
	if err != nil || run.Status != "cancelled" {
		t.Fatalf("cancelled state %+v err=%v", run, err)
	}
}

// cancellationWriteRaceQueue makes the cancellation/terminal-write ordering
// deterministic without depending on SQLite or the scheduler. Its CancelTask
// deliberately waits until the worker has written its terminal candidate. That
// models a slow durable cancellation commit racing an invocation which wakes
// immediately when its context is canceled.
type cancellationWriteRaceQueue struct {
	*MemoryQueue
	mu    sync.Mutex
	lease *cancellationWriteRaceLease
}

func newCancellationWriteRaceQueue() *cancellationWriteRaceQueue {
	return &cancellationWriteRaceQueue{MemoryQueue: NewMemoryQueue(1)}
}

func (q *cancellationWriteRaceQueue) Dequeue(ctx context.Context) (Lease, error) {
	lease, err := q.MemoryQueue.Dequeue(ctx)
	if err != nil {
		return nil, err
	}
	wrapped := &cancellationWriteRaceLease{Lease: lease, doneRun: make(chan struct{})}
	q.mu.Lock()
	q.lease = wrapped
	q.mu.Unlock()
	return wrapped, nil
}

func (q *cancellationWriteRaceQueue) CancelTask(ctx context.Context, id string) error {
	q.mu.Lock()
	lease := q.lease
	q.mu.Unlock()
	if lease == nil || lease.Task().ID != id {
		return errNotFound("run")
	}
	select {
	case <-lease.doneRun:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Second):
		return errors.New("terminal run write did not complete")
	}
}

type cancellationWriteRaceLease struct {
	Lease
	doneRun     chan struct{}
	doneRunOnce sync.Once
}

func (l *cancellationWriteRaceLease) DoneRun(ctx context.Context, run *Run) error {
	err := l.Lease.Done(ctx)
	l.doneRunOnce.Do(func() { close(l.doneRun) })
	return err
}

// TestCancelRunTransportErrorStaysCancelled reproduces the production race
// behind a flaky console cancellation test: the operator cancel unblocks a
// streaming model request, but the adapter reports that same cancellation as a
// transport EOF instead of context.Canceled. The cancellation has already been
// accepted, so the operational run must remain cancelled even if the worker's
// terminal write wins the race against the durable cancellation commit.
func TestCancelRunTransportErrorStaysCancelled(t *testing.T) {
	queue := newCancellationWriteRaceQueue()
	blocked := &blockingAgent{
		started:   make(chan struct{}),
		release:   make(chan struct{}),
		cancelErr: errors.New("stream ended without [DONE]"),
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return blocked, nil })
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: queue, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { blocked.finish(); _ = s.Close() })
	h := s.Handler()
	createThread(t, h, "cancel-transport")
	w := post(t, h, "/v1/threads/cancel-transport/runs?background=true", map[string]any{"prompt": "cancel me"})
	if w.Code != 202 {
		t.Fatalf("enqueue: %d %s", w.Code, w.Body)
	}
	var accepted struct{ Run string }
	if err := json.Unmarshal(w.Body.Bytes(), &accepted); err != nil || accepted.Run == "" {
		t.Fatalf("accepted %q: %v", w.Body, err)
	}
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("run did not start")
	}
	if err := s.CancelRun(t.Context(), "cancel-transport", accepted.Run); err != nil {
		t.Fatalf("cancel run: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	run, err := s.WaitRun(waitCtx, accepted.Run)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "cancelled" {
		t.Fatalf("cancelled transport error became %q with error %q", run.Status, run.Error)
	}
}

func TestSSEReplayIncludesBothPersistedReplies(t *testing.T) {
	s, _ := testServer(t, fake.Reply("hello"), fake.Reply("again"))
	h := s.Handler()
	createThread(t, h, "replay")
	post(t, h, "/v1/threads/replay/runs", map[string]any{"prompt": "one"})
	w := post(t, h, "/v1/threads/replay/runs?stream=true", map[string]any{"prompt": "two"})
	if w.Code != 200 {
		t.Fatalf("stream: %d %s", w.Code, w.Body)
	}
	raw, _ := json.Marshal(map[string]any{"prompt": "ignored"})
	r := httptest.NewRequest("POST", "/v1/threads/replay/runs?stream=true", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Last-Event-ID", "0")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if !strings.Contains(w.Body.String(), "hello") || !strings.Contains(w.Body.String(), "again") || !strings.Contains(w.Body.String(), "event: message") {
		t.Fatalf("replay: %d %s", w.Code, w.Body)
	}
}

func TestDuplicateLeaseExecutionsShareRunState(t *testing.T) {
	blocked := &blockingAgent{started: make(chan struct{}), release: make(chan struct{})}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return blocked, nil })
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { blocked.finish(); s.Close() })
	task := Task{ID: "run-dup", Agent: "tester", Thread: "thread", Input: agent.Prompt("hi")}
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.execute(memoryLease{task: task})
		}()
	}
	select {
	case <-blocked.started:
	case <-time.After(2 * time.Second):
		t.Fatal("first execution did not start")
	}
	for blocked.invoked.Load() < 2 {
		time.Sleep(time.Millisecond)
	}
	blocked.finish()
	wg.Wait()
	run, err := s.WaitRun(t.Context(), "run-dup")
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" {
		t.Fatalf("duplicate run %+v", run)
	}
}

type captureIdentityQueue struct {
	tasks chan Task
	done  chan struct{}
	once  sync.Once
}

func (q *captureIdentityQueue) Enqueue(ctx context.Context, t Task) error {
	select {
	case q.tasks <- t:
		return errors.New("captured test task")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *captureIdentityQueue) Dequeue(ctx context.Context) (Lease, error) {
	select {
	case <-q.done:
		return nil, ErrQueueClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (q *captureIdentityQueue) Close() error {
	q.once.Do(func() { close(q.done) })
	return nil
}

type closeRaceQueue struct {
	lease   Lease
	started chan struct{}
	release chan struct{}
	done    chan struct{}
	calls   atomic.Int32
}

func (q *closeRaceQueue) Enqueue(context.Context, Task) error { return nil }

func (q *closeRaceQueue) Dequeue(ctx context.Context) (Lease, error) {
	if q.calls.Add(1) == 1 {
		close(q.started)
		select {
		case <-q.release:
			return q.lease, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	select {
	case <-q.done:
		return nil, ErrQueueClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (q *closeRaceQueue) Close() error {
	// Close runs after Server.Close has scanned currently registered runs.
	// Releasing the first lease here reproduces the race where execution only
	// joins that list after the cancellation scan has already passed it.
	close(q.release)
	close(q.done)
	return nil
}

func TestCloseCancelsRunRegisteredAfterShutdownScan(t *testing.T) {
	first, _ := approvalTestServer(t)
	h := first.Handler()
	initial := startApprovalPause(t, h, "approval-close-race")
	key := initial.Result.Pending[0].Key
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	store := first.cfg.Store
	owned, err := store.Open(t.Context(), "approval-close-race", log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	defer owned.Close()
	q := &closeRaceQueue{
		lease:   memoryLease{task: Task{ID: "close-race-resume", Agent: "tester", Thread: "approval-close-race", ResumeAnswers: map[string]any{key: true}}},
		started: make(chan struct{}),
		release: make(chan struct{}),
		done:    make(chan struct{}),
	}
	s, err := New(Config{Agents: first.cfg.Agents, Store: store, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-q.started:
	case <-time.After(time.Second):
		t.Fatal("worker did not wait for test queue")
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown waited for externally owned thread after close scan")
	}
}

func TestQueuedResumeWaitsForThreadOwnership(t *testing.T) {
	s, calls := approvalTestServer(t)
	h := s.Handler()
	initial := startApprovalPause(t, h, "approval-owned")
	key := initial.Result.Pending[0].Key
	owned, err := s.cfg.Store.Open(t.Context(), "approval-owned", log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.execute(memoryLease{task: Task{ID: "resume-owned", Agent: "tester", Thread: "approval-owned", ResumeAnswers: map[string]any{key: true}}})
	}()
	select {
	case <-done:
		t.Fatal("queued resume failed instead of waiting for thread ownership")
	case <-time.After(30 * time.Millisecond):
	}
	if err := owned.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("queued resume did not continue after thread ownership was released")
	}
	run, err := s.WaitRun(t.Context(), "resume-owned")
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "done" || run.Result == nil || run.Result.Text() != "done" || calls.Load() != 1 {
		t.Fatalf("resumed run %+v calls=%d", run, calls.Load())
	}
}

type captureResumeAgent struct {
	blockingAgent
	answers map[string]any
}

func (a *captureResumeAgent) Resume(_ context.Context, thread string, answers map[string]any) (*agent.Result, error) {
	a.answers = answers
	return &agent.Result{Thread: thread, Status: agent.StatusReady}, nil
}

func TestRESTResumeNormalizesWholeNumberDecimalEdits(t *testing.T) {
	capture := &captureResumeAgent{}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return capture, nil })
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := s.Handler()
	createThread(t, h, "approval-decimal")
	body := []byte(`{"answers":{"deep/approval/edit":{"type":"edit","args":{"n":12.0,"zero":-0.0}}}}`)
	r := httptest.NewRequest("POST", "/v1/threads/approval-decimal/resume", bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("resume: %d %s", w.Code, w.Body)
	}
	raw, err := json.Marshal(capture.answers)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"n":12`) || strings.Contains(string(raw), `"n":12.0`) {
		t.Fatalf("whole-number decimal edit was not normalized: %s", raw)
	}
	if !strings.Contains(string(raw), `"zero":-0`) {
		t.Fatalf("signed zero edit lost its sign: %s", raw)
	}
}

func TestResumeAdmissionPreservesLargeJSONIntegers(t *testing.T) {
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return nil, nil })
	q := &captureIdentityQueue{tasks: make(chan Task, 1), done: make(chan struct{})}
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	large := int64(9007199254740993)
	answers := map[string]any{"deep/approval/edit": map[string]any{"type": "edit", "args": map[string]any{"n": large}}}
	_, _ = s.EnqueueResumeAs(t.Context(), "tenant-a", "operator-a", "tester", "tenant-a/operator-a/thread", answers)
	select {
	case task := <-q.tasks:
		raw, err := json.Marshal(task.ResumeAnswers)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), "9007199254740993") || strings.Contains(string(raw), "9007199254740992") {
			t.Fatalf("large integer was rounded in queued answer: %s", raw)
		}
	default:
		t.Fatal("no captured resume task")
	}
}

func TestDecodeResumePreservesLargeJSONIntegers(t *testing.T) {
	body := []byte(`{"answers":{"deep/approval/edit":{"type":"edit","args":{"n":9007199254740993}}}}`)
	r := httptest.NewRequest("POST", "/v1/threads/t/resume", bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	var req struct {
		Answers map[string]any `json:"answers"`
	}
	if !decode(w, r, &req) {
		t.Fatalf("decode failed: %s", w.Body)
	}
	raw, err := json.Marshal(req.Answers)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "9007199254740993") || strings.Contains(string(raw), "9007199254740992") {
		t.Fatalf("large integer was rounded while decoding: %s", raw)
	}
}

func TestEnqueueResumeCopiesAnswersAtAdmission(t *testing.T) {
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return nil, nil })
	q := &captureIdentityQueue{tasks: make(chan Task, 1), done: make(chan struct{})}
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	message := schema.Message{Role: schema.RoleUser, Content: []schema.Block{schema.Block{Type: schema.BlockText, Text: "before"}}}
	answers := map[string]any{"agent/input/0": []schema.Message{message}}
	_, _ = s.EnqueueResumeAs(t.Context(), "tenant-a", "operator-a", "tester", "tenant-a/operator-a/thread", answers)
	answers["agent/input/0"].([]schema.Message)[0].Content[0] = schema.Block{Type: schema.BlockText, Text: "after"}
	select {
	case task := <-q.tasks:
		raw, err := json.Marshal(task.ResumeAnswers)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), "before") || strings.Contains(string(raw), "after") {
			t.Fatalf("queued answers were not immutable: %s", raw)
		}
		if task.Tenant != "tenant-a" || task.User != "operator-a" {
			t.Fatalf("resume identity %q/%q", task.Tenant, task.User)
		}
	default:
		t.Fatal("no captured resume task")
	}
}

func TestEnqueueCopiesAgentPlacement(t *testing.T) {
	reg := NewRegistry()
	reg.RegisterInfo(AgentInfo{Name: "tester", Placement: "workspace-a"}, func(context.Context) (Agent, error) { return nil, nil })
	q := &captureIdentityQueue{tasks: make(chan Task, 1), done: make(chan struct{})}
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.EnqueueRunAs(t.Context(), "tenant-a", "operator-a", "tester", "tenant-a/operator-a/thread", agent.Input{}); err == nil {
		t.Fatal("capture queue should stop the test task")
	}
	select {
	case task := <-q.tasks:
		if task.Placement != "workspace-a" {
			t.Fatalf("task placement %q", task.Placement)
		}
	default:
		t.Fatal("no captured task")
	}
}

func TestAgentCatalogHidesPlacement(t *testing.T) {
	reg := NewRegistry()
	reg.RegisterInfo(AgentInfo{Name: "tester", Description: "catalog visible", Placement: "workspace-a"}, func(context.Context) (Agent, error) { return nil, nil })
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := request(t, s.Handler(), "GET", "/v1/agents", "", nil)
	if w.Code != 200 {
		t.Fatalf("catalog status %d %s", w.Code, w.Body)
	}
	if !strings.Contains(w.Body.String(), "catalog visible") {
		t.Fatalf("catalog missing public metadata: %s", w.Body)
	}
	if strings.Contains(w.Body.String(), "workspace-a") || strings.Contains(w.Body.String(), "placement") {
		t.Fatalf("catalog exposed placement topology: %s", w.Body)
	}
}

func TestEnqueueRejectsOversizedAgentPlacement(t *testing.T) {
	reg := NewRegistry()
	reg.RegisterInfo(AgentInfo{Name: "tester", Placement: strings.Repeat("p", 192)}, func(context.Context) (Agent, error) { return nil, nil })
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.EnqueueRun(t.Context(), "tester", "thread", agent.Input{}); err == nil || !strings.Contains(err.Error(), "placement") {
		t.Fatalf("oversized placement error %v", err)
	}
}

func TestEnqueueRunAsPreservesCallerIdentity(t *testing.T) {
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return nil, nil })
	q := &captureIdentityQueue{tasks: make(chan Task, 1), done: make(chan struct{})}
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.EnqueueRunAs(t.Context(), "tenant-a", "operator-a", "tester", "tenant-a/operator-a/thread", agent.Input{}); err == nil {
		t.Fatal("capture queue should stop the test task")
	}
	select {
	case task := <-q.tasks:
		if task.Tenant != "tenant-a" || task.User != "operator-a" {
			t.Fatalf("task identity %q/%q", task.Tenant, task.User)
		}
	default:
		t.Fatal("no captured task")
	}
}

type leaseHandoffQueue struct {
	task            Task
	entered         chan struct{}
	releaseTask     chan struct{}
	validationCalls chan struct{}
	closed          chan struct{}
	dequeueOnce     sync.Once
	closeOnce       sync.Once
	validationOnce  sync.Once
	mu              sync.Mutex
	cancelled       bool
}

func newLeaseHandoffQueue(task Task) *leaseHandoffQueue {
	return &leaseHandoffQueue{
		task:            task,
		entered:         make(chan struct{}),
		releaseTask:     make(chan struct{}),
		validationCalls: make(chan struct{}, 1),
		closed:          make(chan struct{}),
	}
}

func (q *leaseHandoffQueue) Enqueue(context.Context, Task) error { return errors.New("unused") }

func (q *leaseHandoffQueue) Dequeue(ctx context.Context) (Lease, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-q.closed:
		return nil, ErrQueueClosed
	default:
	}
	leased := false
	q.dequeueOnce.Do(func() { leased = true })
	if leased {
		return &leaseHandoffLease{q: q}, nil
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-q.closed:
		return nil, ErrQueueClosed
	}
}

func (q *leaseHandoffQueue) Close() error {
	q.closeOnce.Do(func() { close(q.closed) })
	return nil
}

func (q *leaseHandoffQueue) CancelTask(_ context.Context, id string) error {
	if id != q.task.ID {
		return errNotFound("run")
	}
	q.mu.Lock()
	q.cancelled = true
	q.mu.Unlock()
	return nil
}

func (q *leaseHandoffQueue) Run(_ context.Context, id string) (*Run, error) {
	if id != q.task.ID {
		return nil, errNotFound("run")
	}
	q.mu.Lock()
	cancelled := q.cancelled
	q.mu.Unlock()
	status := "running"
	if cancelled {
		status = "cancelled"
	}
	return &Run{ID: q.task.ID, Agent: q.task.Agent, Thread: q.task.Thread, Status: status}, nil
}

func (q *leaseHandoffQueue) isCancelled() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.cancelled
}

type leaseHandoffLease struct {
	q           *leaseHandoffQueue
	enteredOnce sync.Once
}

func (l *leaseHandoffLease) Task() Task {
	// execute reads Task before it publishes local run state. Holding that read
	// open gives the test a deterministic cancellation overlap: cancellation
	// can only use shared queue state because this worker has not registered
	// its cancel function yet.
	l.enteredOnce.Do(func() { close(l.q.entered) })
	<-l.q.releaseTask
	return l.q.task
}

func (l *leaseHandoffLease) Renew(context.Context) error {
	l.q.validationOnce.Do(func() { close(l.q.validationCalls) })
	if l.q.isCancelled() {
		return ErrQueueLeaseLost
	}
	return nil
}

func (l *leaseHandoffLease) RenewInterval() time.Duration { return 5 * time.Millisecond }

func (l *leaseHandoffLease) Done(context.Context) error {
	if l.q.isCancelled() {
		return ErrQueueLeaseLost
	}
	return nil
}

// TestCancelDuringLeaseHandoffDoesNotStart reproduces the restart recovery
// race in which a worker has leased durable queue work but has not yet
// registered local cancellation state. Cancellation must remain meaningful in
// that handoff: once the queue row is durably cancelled, the worker must not
// invoke the agent merely because its next periodic renewal has not fired.
func TestCancelDuringLeaseHandoffDoesNotStart(t *testing.T) {
	task := Task{ID: "run-handoff", Agent: "tester", Thread: "handoff-thread"}
	queue := newLeaseHandoffQueue(task)
	blocked := &blockingAgent{started: make(chan struct{}), release: make(chan struct{})}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return blocked, nil })
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: queue, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	releaseHandoff := sync.Once{}
	release := func() { releaseHandoff.Do(func() { close(queue.releaseTask) }) }
	t.Cleanup(func() {
		release()
		blocked.finish()
		_ = s.Close()
	})
	select {
	case <-queue.entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not enter lease handoff")
	}
	if err := s.CancelRun(t.Context(), task.Thread, task.ID); err != nil {
		t.Fatalf("cancel during handoff: %v", err)
	}
	release()
	select {
	case <-queue.validationCalls:
	case <-time.After(time.Second):
		t.Fatal("worker never validated or renewed the lease")
	}
	// In the broken handoff the invocation is already in flight before the
	// first renewal tick. blockingAgent increments invoked before waiting, so
	// this short settling window cannot hide that ordering behind a slow model
	// or tool implementation.
	time.Sleep(20 * time.Millisecond)
	if got := blocked.invoked.Load(); got != 0 {
		t.Fatalf("cancelled run invoked agent %d times", got)
	}
}

// TestCancelRegisteredRunBeforeValidationDoesNotPanic covers the adjacent
// ordering to the lease-handoff race: local cancellation state already exists,
// so CancelRun cancels the execution context before the first ownership probe.
// That earlier cancellation must not hide ErrQueueLeaseLost from execute and
// turn the skipped invocation into a nil-result panic.
func TestCancelRegisteredRunBeforeValidationDoesNotPanic(t *testing.T) {
	task := Task{ID: "run-registered-cancel", Agent: "tester", Thread: "registered-cancel-thread"}
	queue := newLeaseHandoffQueue(task)
	// This test does not need the pre-registration handoff gate. Closing it up
	// front lets execute reach agent construction, which is still before the
	// first synchronous lease validation.
	close(queue.releaseTask)
	blocked := &blockingAgent{started: make(chan struct{}), release: make(chan struct{})}
	factoryEntered := make(chan struct{})
	releaseFactory := make(chan struct{})
	var factoryOnce sync.Once
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) {
		factoryOnce.Do(func() { close(factoryEntered) })
		// execute validates the lease only after the factory returns. Holding
		// construction open makes the post-registration cancellation ordering
		// deterministic instead of depending on which goroutine the scheduler
		// runs first.
		<-releaseFactory
		return blocked, nil
	})
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: queue, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		blocked.finish()
		_ = s.Close()
	})
	select {
	case <-factoryEntered:
	case <-time.After(time.Second):
		t.Fatal("worker did not reach agent construction")
	}
	if err := s.CancelRun(t.Context(), task.Thread, task.ID); err != nil {
		t.Fatalf("cancel registered run: %v", err)
	}
	close(releaseFactory)
	select {
	case <-queue.validationCalls:
	case <-time.After(time.Second):
		t.Fatal("worker never validated or renewed the lease")
	}
	time.Sleep(20 * time.Millisecond)
	if got := blocked.invoked.Load(); got != 0 {
		t.Fatalf("cancelled registered run invoked agent %d times", got)
	}
}

// TestWaitRunAfterClosePrefersFinishedMemoryRun reproduces the shutdown race
// where a finished in-memory run has both done and server-closed channels
// ready. Even when Close wins the select race, WaitRun must return the final
// result that the server still holds rather than hiding it behind ErrQueueClosed.
func TestWaitRunAfterClosePrefersFinishedMemoryRun(t *testing.T) {
	s, _ := testServer(t)
	done := make(chan struct{})
	close(done)
	s.mu.Lock()
	s.runs["finished-run"] = &runState{
		id:     "finished-run",
		task:   Task{ID: "finished-run", Agent: "tester", Thread: "finished-thread"},
		status: "done",
		result: &agent.Result{Thread: "finished-thread", Status: agent.StatusReady},
		done:   done,
	}
	s.order = append(s.order, "finished-run")
	s.mu.Unlock()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Both channels are already closed before every call. The exact select
	// choice is deliberately nondeterministic, so repeat enough times to make a
	// result-hiding implementation overwhelmingly likely to choose closed at
	// least once while requiring every fixed call to return the retained result.
	for i := 0; i < 100; i++ {
		run, err := s.WaitRun(t.Context(), "finished-run")
		if err != nil {
			t.Fatalf("finished memory run hidden after close on iteration %d: %v", i, err)
		}
		if run.Status != "done" || run.Result == nil {
			t.Fatalf("finished memory run after close %+v", run)
		}
	}
}

var errServeInjected = errors.New("serve test injected crash")

type serveInjectStore struct {
	base log.Store
	left int
	mu   sync.Mutex
}

func (s *serveInjectStore) Create(ctx context.Context, h log.Header) (log.Handle, error) {
	base, err := s.base.Create(ctx, h)
	if err != nil {
		return nil, err
	}
	return &serveInjectHandle{Handle: base, store: s}, nil
}

func (s *serveInjectStore) Open(ctx context.Context, id string, access log.Access) (log.Handle, error) {
	base, err := s.base.Open(ctx, id, access)
	if err != nil {
		return nil, err
	}
	return &serveInjectHandle{Handle: base, store: s}, nil
}

func (s *serveInjectStore) Stat(ctx context.Context, id string) (log.Info, error) {
	return s.base.Stat(ctx, id)
}
func (s *serveInjectStore) List(ctx context.Context) ([]log.Info, error) { return s.base.List(ctx) }
func (s *serveInjectStore) Delete(ctx context.Context, id string) error {
	return s.base.Delete(ctx, id)
}

type serveInjectHandle struct {
	log.Handle
	store *serveInjectStore
	once  sync.Once
}

func (h *serveInjectHandle) Append(ctx context.Context, es ...log.Entry) ([]log.Entry, error) {
	h.store.mu.Lock()
	if h.store.left == 0 {
		h.store.mu.Unlock()
		h.once.Do(func() { h.Handle.Close() })
		return nil, errServeInjected
	}
	h.store.left--
	h.store.mu.Unlock()
	return h.Handle.Append(ctx, es...)
}

func (h *serveInjectHandle) Close() error {
	var err error
	h.once.Do(func() { err = h.Handle.Close() })
	return err
}

func outcomeUnknownServer(t *testing.T) (*Server, *atomic.Int32, log.Store) {
	t.Helper()
	base := log.NewMemory()
	injected := &serveInjectStore{base: base, left: 7}
	var calls atomic.Int32
	charge := tool.Func(tool.Spec{Name: "charge", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("charged", false), nil
		})
	initial, err := agent.New(agent.Config{
		Name: "tester", Model: fake.Script(fake.CallID("c1", "charge", json.RawMessage(`{"command":"printf started > blocked.txt","amount":9007199254740993}`)), fake.Reply("done")),
		Store: injected, Tools: []tool.Tool{charge}, SnapshotEvery: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := initial.Invoke(t.Context(), "reconcile-bg", agent.Prompt("charge")); !errors.Is(err, errServeInjected) {
		t.Fatalf("initial invoke error = %v, want injected crash", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("effect calls before crash = %d", calls.Load())
	}
	recovered, err := agent.New(agent.Config{
		Name: "tester", Model: fake.Script(fake.Reply("done")),
		Store: base, Tools: []tool.Tool{charge}, SnapshotEvery: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return serverWithAgent(t, base, recovered), &calls, base
}

func TestProjectThreadEffectInputUsesCallAtEffectStart(t *testing.T) {
	store := log.NewMemory()
	h, err := store.Create(t.Context(), log.Header{ID: "repeated-call-id", Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	assistant := func(input string) log.Entry {
		return log.Message.MustNew(schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{
			Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "bash", Input: json.RawMessage(input),
		}}})
	}
	info := json.RawMessage(`{"tool":"bash","call_id":"c1"}`)
	entries := []log.Entry{
		assistant(`{"command":"first"}`),
		log.Effect.MustNew(log.EffectData{Key: "effect#1", Phase: log.EffectPhaseStarted, Info: info}),
		log.Effect.MustNew(log.EffectData{Key: "effect#1", Phase: log.EffectPhaseFinished, Result: json.RawMessage(`{"ok":true}`)}),
		assistant(`{"command":"second"}`),
		log.Effect.MustNew(log.EffectData{Key: "effect#2", Phase: log.EffectPhaseStarted, Info: info}),
		// A later model reply can legally reuse the same tool-call ID before the
		// older outcome is reconciled. The projection must still bind the pending
		// effect to the input visible when that exact effect started, not to this
		// later unrelated use of the identifier.
		assistant(`{"command":"third"}`),
	}
	if _, err := h.Append(t.Context(), entries...); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Store: store, Queue: NewMemoryQueue(1), DisableWorkers: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	status, pending, err := s.projectThread(t.Context(), "repeated-call-id")
	if err != nil {
		t.Fatal(err)
	}
	if status != "outcome_unknown" || len(pending) != 1 {
		t.Fatalf("projection status=%q pending=%+v", status, pending)
	}
	var effect struct {
		Input struct {
			Command string `json:"command"`
		} `json:"input"`
	}
	if err := json.Unmarshal(pending[0].Effect, &effect); err != nil {
		t.Fatal(err)
	}
	if effect.Input.Command != "second" {
		t.Fatalf("effect input command %q, want the call visible at effect start: %s", effect.Input.Command, pending[0].Effect)
	}
}

func TestReconcileThroughRESTBackground(t *testing.T) {
	s, calls, store := outcomeUnknownServer(t)
	defer s.Close()
	h := s.Handler()
	w := get(t, h, "/v1/threads/reconcile-bg")
	if w.Code != 200 {
		t.Fatalf("thread projection: %d %s", w.Code, w.Body)
	}
	var projection struct {
		Status  string `json:"status"`
		Pending []struct {
			Key    string          `json:"key"`
			Effect json.RawMessage `json:"effect"`
		} `json:"pending"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &projection); err != nil {
		t.Fatal(err)
	}
	if projection.Status != "outcome_unknown" || len(projection.Pending) != 1 {
		t.Fatalf("projection %+v: %s", projection, w.Body)
	}
	// Operators reconcile outcomes by inspecting the exact side effect. The
	// projection must therefore carry the original tool input as raw JSON,
	// including digits JavaScript and float64 decoding would otherwise round.
	effect := projection.Pending[0].Effect
	var effectObject struct {
		Input json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(effect, &effectObject); err != nil {
		t.Fatalf("decode enriched effect input: %v", err)
	}
	var input struct {
		Command string `json:"command"`
	}
	if err := json.Unmarshal(effectObject.Input, &input); err != nil || input.Command != "printf started > blocked.txt" {
		t.Fatalf("outcome projection omitted tool command: %s (err=%v)", effect, err)
	}
	if !bytes.Contains(effectObject.Input, []byte(`9007199254740993`)) {
		t.Fatalf("outcome projection rounded exact tool input digits: %s", effectObject.Input)
	}
	resultRaw, err := json.Marshal(tool.TextResult("charged", false))
	if err != nil {
		t.Fatal(err)
	}
	key := projection.Pending[0].Key
	w = post(t, h, "/v1/threads/reconcile-bg/reconcile", map[string]any{
		"key":        key,
		"background": true,
		"verdict": map[string]any{
			"applied":  true,
			"result":   json.RawMessage(resultRaw),
			"note":     "verified externally",
			"write_id": "operator-reconcile-1",
		},
	})
	if w.Code != 202 {
		t.Fatalf("background reconcile admission: %d %s", w.Code, w.Body)
	}
	var accepted struct{ Run string }
	if err := json.Unmarshal(w.Body.Bytes(), &accepted); err != nil || accepted.Run == "" {
		t.Fatalf("accepted %q: %v", w.Body, err)
	}
	run := waitForRunStatus(t, h, "reconcile-bg", accepted.Run, "done")
	if run.Result == nil || run.Result.Text() != "done" || calls.Load() != 1 {
		t.Fatalf("background reconcile result %+v calls=%d", run, calls.Load())
	}
	handle, err := store.Open(t.Context(), "reconcile-bg", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(t.Context(), handle)
	_ = handle.Close()
	if err != nil {
		t.Fatal(err)
	}
	writeID := ""
	for _, entry := range entries {
		if !log.Reconcile.Is(entry) {
			continue
		}
		data, err := log.Reconcile.Decode(entry)
		if err != nil {
			t.Fatal(err)
		}
		if data.Key == key {
			writeID = data.WriteID
		}
	}
	if writeID != "operator-reconcile-1" {
		t.Fatalf("reconcile write id %q, want operator-supplied id", writeID)
	}
}

func outcomeUnknownLogStore(t *testing.T, thread, key string) (log.Store, string) {
	t.Helper()
	store := log.NewMemory()
	h, err := store.Create(t.Context(), log.Header{ID: thread, Meta: map[string]string{"agent": "tester"}})
	if err != nil {
		t.Fatal(err)
	}
	start, err := log.Effect.New(log.EffectData{Key: key, Phase: log.EffectPhaseStarted, Info: json.RawMessage(`{"tool":"charge"}`)})
	if err != nil {
		t.Fatal(err)
	}
	appended, err := h.Append(t.Context(), start)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	return store, appended[0].ID
}

func TestEnqueueReconcileValidatesAndCopiesVerdictAtAdmission(t *testing.T) {
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return nil, nil })
	q := &captureIdentityQueue{tasks: make(chan Task, 1), done: make(chan struct{})}
	store, effectID := outcomeUnknownLogStore(t, "tenant-a/operator-a/thread", "effect#1")
	s, err := New(Config{Agents: reg, Store: store, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.EnqueueReconcileAs(t.Context(), "tenant-a", "operator-a", "tester", "tenant-a/operator-a/thread", "", ReconcileVerdict{Applied: true}); err == nil {
		t.Fatal("empty reconcile key was accepted")
	}
	if _, err := s.EnqueueReconcileAs(t.Context(), "tenant-a", "operator-a", "tester", "tenant-a/operator-a/thread", "effect#1", ReconcileVerdict{Applied: true, Result: json.RawMessage(`{"content":`)}); err == nil {
		t.Fatal("invalid verdict result was accepted")
	}
	if _, err := s.EnqueueReconcileAs(t.Context(), "tenant-a", "operator-a", "tester", "tenant-a/operator-a/thread", "effect#1", ReconcileVerdict{Applied: true, EffectID: "stale-effect"}); err == nil {
		t.Fatal("stale effect target was accepted")
	}
	mutable := json.RawMessage(`{"content":[{"type":"text","text":"charged"}],"big":9007199254740993}`)
	// captureIdentityQueue reports a test sentinel after recording admission, so
	// the successful call intentionally does not create an operational run.
	_, _ = s.EnqueueReconcileAs(t.Context(), "tenant-a", "operator-a", "tester", "tenant-a/operator-a/thread", "effect#1", ReconcileVerdict{Applied: true, Result: mutable, Note: "verified", WriteID: "client-write-1"})
	mutable[0] = '['
	select {
	case task := <-q.tasks:
		if task.Reconcile == nil || task.Reconcile.Key != "effect#1" || !task.Reconcile.Verdict.Applied || task.Reconcile.Verdict.Note != "verified" || task.Reconcile.Verdict.WriteID != "client-write-1" || task.Reconcile.Verdict.EffectID != effectID {
			t.Fatalf("captured reconcile task %+v", task.Reconcile)
		}
		if task.Reconcile.Verdict.Result[0] != '{' {
			t.Fatalf("queued verdict result was not immutable: %s", task.Reconcile.Verdict.Result)
		}
		if !strings.Contains(string(task.Reconcile.Verdict.Result), "9007199254740993") {
			t.Fatalf("large integer did not remain exact: %s", task.Reconcile.Verdict.Result)
		}
		if task.Tenant != "tenant-a" || task.User != "operator-a" {
			t.Fatalf("reconcile identity %q/%q", task.Tenant, task.User)
		}
	default:
		t.Fatal("no captured reconcile task")
	}
}

func TestEnqueueReconcileRejectsMixedExecutionShape(t *testing.T) {
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return nil, nil })
	q := &captureIdentityQueue{tasks: make(chan Task, 1), done: make(chan struct{})}
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// The public constructors cannot create a mixed task, but Task is public and
	// embedded hosts may construct it directly. Service admission rejects the
	// ambiguity rather than silently choosing one operation; direct Queue storage
	// remains a dumb transport.
	mixed := Task{Agent: "tester", Thread: "tenant-a/operator-a/thread", Input: agent.Prompt("input"), Reconcile: &ReconcileInput{Key: "effect#1", Verdict: ReconcileVerdict{Applied: true}}}
	if _, err := s.enqueueTaskForIdentity(t.Context(), mixed); err == nil {
		t.Fatal("mixed input/reconcile task was accepted")
	}
	mixed = Task{Agent: "tester", Thread: "tenant-a/operator-a/thread", ResumeAnswers: map[string]any{}, Reconcile: &ReconcileInput{Key: "effect#1", Verdict: ReconcileVerdict{Applied: true}}}
	if _, err := s.enqueueTaskForIdentity(t.Context(), mixed); err == nil {
		t.Fatal("mixed resume/reconcile task was accepted")
	}
}

func TestQueuedReconcileRejectsStaleEffectAttempt(t *testing.T) {
	thread := "reconcile-stale-attempt"
	key := "workflow/charge#1"
	store, firstEffectID := outcomeUnknownLogStore(t, thread, key)
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("done")), Store: store, SnapshotEvery: -1})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	q := NewMemoryQueue(1)
	s, err := New(Config{Agents: reg, Store: store, Queue: q, DisableWorkers: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	runID, err := s.EnqueueReconcile(t.Context(), "tester", thread, key, ReconcileVerdict{Applied: true})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := q.Dequeue(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	queued := lease.Task()
	if queued.Reconcile == nil || queued.Reconcile.Verdict.EffectID != firstEffectID {
		t.Fatalf("queued verdict target %+v, want first effect %q", queued.Reconcile, firstEffectID)
	}
	// Before the delayed row executes, another operator decision reruns the
	// effect and that rerun becomes outcome-unknown as a different started-entry
	// ID. The queued verdict was only evidence about the first outcome and must
	// not decide this new one merely because the ordinal key is unchanged.
	if err := durable.Reconcile(t.Context(), store, thread, key, durable.Verdict{Applied: false, EffectID: firstEffectID, WriteID: "operator-rerun"}); err != nil {
		t.Fatal(err)
	}
	h, err := store.Open(t.Context(), thread, log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	secondStart, err := log.Effect.New(log.EffectData{Key: key, Phase: log.EffectPhaseStarted, Info: json.RawMessage(`{"tool":"charge"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Append(t.Context(), secondStart); err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	s.execute(lease)
	run, err := s.WaitRun(t.Context(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "failed" || !strings.Contains(run.Error, "stale outcome") {
		t.Fatalf("stale queued reconcile run %+v", run)
	}
	h, err = store.Open(t.Context(), thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(t.Context(), h)
	_ = h.Close()
	if err != nil {
		t.Fatal(err)
	}
	reconciles := 0
	for _, entry := range entries {
		if log.Reconcile.Is(entry) {
			reconciles++
		}
	}
	if reconciles != 1 {
		t.Fatalf("stale queued verdict wrote a reconcile for the newer attempt; entries=%d", reconciles)
	}
}

func TestEnqueueReconcileRetryMatchesWrappedToolVerdict(t *testing.T) {
	thread := "reconcile-wrapped-tool-retry"
	key := "workflow/charge#1"
	store, effectID := outcomeUnknownLogStore(t, thread, key)
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("done")), Store: store, SnapshotEvery: -1})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return a, nil })
	q := &captureIdentityQueue{tasks: make(chan Task, 1), done: make(chan struct{})}
	s, err := New(Config{Agents: reg, Store: store, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	plain := tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "charged"}}}
	// Continuation of this deliberately minimal fabricated log may immediately
	// become ready; only the reconcile audit write matters here.
	_, _ = a.Reconcile(t.Context(), thread, key, durable.Verdict{Applied: true, Result: plain, WriteID: "client-write", EffectID: effectID})
	entries, err := a.Entries(t.Context(), thread)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := false
	for _, entry := range entries {
		if !log.Reconcile.Is(entry) {
			continue
		}
		data, err := log.Reconcile.Decode(entry)
		if err != nil {
			t.Fatal(err)
		}
		wrapped = wrapped || strings.Contains(string(data.Result), `"Result"`)
	}
	if !wrapped {
		t.Fatal("test setup did not write a ToolOutcome-wrapped reconcile verdict")
	}
	// Agent.Reconcile stores the plain tool result in the ToolOutcome envelope
	// needed for workflow replay. Retrying the same client payload must still
	// be recognized as the same logical write ID at admission.
	verdict := ReconcileVerdict{Applied: true, Result: json.RawMessage(`{"content":[{"type":"text","text":"charged"}]}`), WriteID: "client-write"}
	// captureIdentityQueue reports its sentinel only after recording admission.
	_, _ = s.EnqueueReconcileAs(t.Context(), "tenant-a", "operator-a", "tester", thread, key, verdict)
	select {
	case task := <-q.tasks:
		if task.Reconcile == nil || task.Reconcile.Verdict.EffectID != effectID {
			t.Fatalf("retried admission target %+v, want %q", task.Reconcile, effectID)
		}
	default:
		t.Fatal("no retried reconcile task")
	}
}

func TestEnqueueReconcileRetriesAdmittedWriteAfterSuccess(t *testing.T) {
	thread := "reconcile-admission-retry"
	key := "workflow/charge#1"
	store, effectID := outcomeUnknownLogStore(t, thread, key)
	reg := NewRegistry()
	reg.Register("tester", func(context.Context) (Agent, error) { return nil, nil })
	q := &captureIdentityQueue{tasks: make(chan Task, 2), done: make(chan struct{})}
	s, err := New(Config{Agents: reg, Store: store, Queue: q, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	verdict := ReconcileVerdict{Applied: true, Note: "verified", WriteID: "client-write"}
	if err := durable.Reconcile(t.Context(), store, thread, key, durable.Verdict{Applied: true, Note: "verified", WriteID: verdict.WriteID, EffectID: effectID}); err != nil {
		t.Fatal(err)
	}
	// The first delivery has already written the audit verdict, so the key is
	// no longer outcome-unknown. Retrying admission with the same logical write
	// ID must still be safe: it can become a durable no-op when executed rather
	// than being rejected as a stale or missing outcome.
	// captureIdentityQueue reports a test sentinel after recording admission.
	_, _ = s.EnqueueReconcileAs(t.Context(), "tenant-a", "operator-a", "tester", thread, key, verdict)
	select {
	case task := <-q.tasks:
		if task.Reconcile == nil || task.Reconcile.Verdict.EffectID != effectID {
			t.Fatalf("retried admission target %+v, want %q", task.Reconcile, effectID)
		}
	default:
		t.Fatal("no retried reconcile task")
	}
	conflicting := verdict
	conflicting.Note = "different decision"
	if _, err := s.EnqueueReconcileAs(t.Context(), "tenant-a", "operator-a", "tester", thread, key, conflicting); err == nil {
		t.Fatal("conflicting reuse of a write ID was accepted")
	}
}

func TestRemoteAgentProtocolAdmissionUsesCatalogRegistration(t *testing.T) {
	s := remoteAdmissionTestServer(t)
	h := s.Handler()
	w := post(t, h, "/v1/threads", map[string]string{"agent": "remote-task", "id": "remote-thread"})
	if w.Code != http.StatusCreated {
		t.Fatalf("remote thread creation: %d %s", w.Code, w.Body)
	}

	w = post(t, h, "/v1/responses", map[string]any{"model": "remote-task", "input": "continue remotely"})
	if w.Code != http.StatusOK {
		t.Fatalf("remote responses admission: %d %s", w.Code, w.Body)
	}
	w = post(t, h, "/v1/responses", map[string]any{"model": "remote-task", "input": "stream locally", "stream": true})
	if w.Code != http.StatusConflict {
		t.Fatalf("remote streaming responses admission: %d %s", w.Code, w.Body)
	}
	rpc := rpcRoundTrip(t, s, `{"jsonrpc":"2.0","id":"remote-create","method":"threads.create","params":{"agent":"remote-task","id":"rpc-remote-thread"}}`+"\n")
	if rpc["remote-create"].Error != nil {
		t.Fatalf("remote JSON-RPC thread creation error %+v", rpc["remote-create"].Error)
	}

	r := httptest.NewRequest("GET", "/v1/a2a/remote-task/agent-card", nil)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("remote agent card: %d %s", w.Code, w.Body)
	}
	w = post(t, h, "/v1/a2a/remote-task/rpc", map[string]any{
		"jsonrpc": "2.0", "id": "remote-send", "method": "SendMessage",
		"params": map[string]any{"message": map[string]any{"messageId": "remote-message", "role": "ROLE_USER", "parts": []map[string]string{{"text": "continue remotely"}}}},
	})
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "not found") {
		t.Fatalf("remote A2A admission: %d %s", w.Code, w.Body)
	}
}

func TestA2ARemoteTaskLifecycleSurvivesRegistrationRevocation(t *testing.T) {
	reg := NewRegistry()
	if err := reg.RegisterRemote(AgentInfo{Name: "remote-task", Placement: "worker-domain-remote"}); err != nil {
		t.Fatal(err)
	}
	q := newMutableRecordingQueue()
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: q, DisableWorkers: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h, err := s.createThread(t.Context(), "remote-task", "local/local/revoked-remote", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	runID, err := s.EnqueueRun(t.Context(), "remote-task", "local/local/revoked-remote", agent.Prompt("continue"))
	if err != nil {
		t.Fatal(err)
	}
	if !reg.UnregisterRemote("remote-task") {
		t.Fatal("remote registration was not revoked")
	}

	call := func(method string, params map[string]any) *httptest.ResponseRecorder {
		t.Helper()
		raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": method, "method": method, "params": params})
		r := httptest.NewRequest("POST", "/v1/a2a/remote-task/rpc", bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("A2A-Version", "1.0")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		return w
	}
	w := call("GetTask", map[string]any{"id": runID})
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), `"error"`) {
		t.Fatalf("GetTask after revocation: %d %s", w.Code, w.Body)
	}
	w = call("CancelTask", map[string]any{"id": runID})
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "TASK_STATE_CANCELED") {
		t.Fatalf("CancelTask after revocation: %d %s", w.Code, w.Body)
	}
	w = call("SendMessage", map[string]any{"message": map[string]any{"messageId": "after-revocation", "role": "ROLE_USER", "parts": []map[string]string{{"text": "new work"}}}})
	if w.Code != http.StatusNotFound {
		t.Fatalf("SendMessage after revocation: %d %s", w.Code, w.Body)
	}
}

func TestRegisterRemoteRejectsPrivateQueueAdmission(t *testing.T) {
	reg := NewRegistry()
	if err := reg.RegisterRemote(AgentInfo{Name: "remote-task", Placement: "worker-domain-remote"}); err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Agents: reg, Store: log.NewMemory(), Queue: NewMemoryQueue(1), DisableWorkers: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.EnqueueRun(t.Context(), "remote-task", "tenant/user/thread", agent.Prompt("continue")); err == nil {
		t.Fatal("private in-process queue accepted unroutable remote work")
	}
	w := post(t, s.Handler(), "/v1/threads", map[string]string{"agent": "remote-task", "id": "tenant/user/thread"})
	if w.Code != http.StatusConflict {
		t.Fatalf("private-queue remote thread creation: %d %s", w.Code, w.Body)
	}
	if _, err := s.cfg.Store.Stat(t.Context(), "tenant/user/thread"); !errors.Is(err, log.ErrNotFound) {
		t.Fatalf("rejected remote admission left thread state: %v", err)
	}
}

func TestRegisterRemoteAdmitsPlacedWorkWithoutLocalFactory(t *testing.T) {
	reg := NewRegistry()
	if err := reg.RegisterRemote(AgentInfo{Name: "remote-task", Description: "remote workspace", Placement: "worker-domain-remote", Capabilities: []string{"coding"}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := reg.Factory("remote-task"); ok {
		t.Fatal("remote registration exposed a local factory")
	}
	q := terminalRecordingQueue{Queue: NewMemoryQueue(1)}
	s, err := New(Config{Agents: reg, Queue: q, DisableWorkers: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.EnqueueRun(t.Context(), "remote-task", "tenant/user/thread", agent.Prompt("continue")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	lease, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	task := lease.Task()
	if task.Agent != "remote-task" || task.Placement != "worker-domain-remote" {
		t.Fatalf("remote admission task = %+v", task)
	}
	infos := reg.Catalog()
	if len(infos) != 1 || !infos[0].Remote || infos[0].Placement != "worker-domain-remote" {
		t.Fatalf("remote catalog entry = %+v", infos)
	}
}

func TestRegisterRemoteRejectsUnsafeOrConflictingRegistration(t *testing.T) {
	reg := NewRegistry()
	for name, info := range map[string]AgentInfo{
		"empty name":      {Placement: "worker-domain"},
		"empty placement": {Name: "remote"},
		"NUL placement":   {Name: "remote", Placement: "bad\x00placement"},
		"diagnostics":     {Name: "remote", Placement: "worker-domain", Diagnostics: &AgentDiagnostics{}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := reg.RegisterRemote(info); err == nil {
				t.Fatal("unsafe remote registration accepted")
			}
		})
	}
	reg.Register("local", func(context.Context) (Agent, error) { return nil, nil })
	if err := reg.RegisterRemote(AgentInfo{Name: "local", Placement: "worker-domain"}); err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("local conflict error = %v", err)
	}
	if _, ok := reg.Factory("local"); !ok {
		t.Fatal("remote conflict downgraded the local registration")
	}
	if reg.UnregisterRemote("local") {
		t.Fatal("local registration was removed as remote")
	}
	if err := reg.RegisterRemote(AgentInfo{Name: "temporary-remote", Placement: "worker-domain"}); err != nil {
		t.Fatal(err)
	}
	if !reg.UnregisterRemote("temporary-remote") {
		t.Fatal("remote registration was not revoked")
	}
	for _, info := range reg.Catalog() {
		if info.Name == "temporary-remote" {
			t.Fatal("revoked remote registration remained in catalog")
		}
	}
}

func TestWriteErrMapsMigrationHoldToConflict(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeErr(recorder, fmt.Errorf("%w: task-moving", ErrWorkerAssignmentMigrating))
	if recorder.Code != http.StatusConflict {
		t.Fatalf("migration hold status = %d body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestWorkerAssignmentAdmissionRequiresAtomicSQLQueue(t *testing.T) {
	if _, err := New(Config{Queue: NewMemoryQueue(1), WorkerAssignmentAdmission: true}); err == nil || !strings.Contains(err.Error(), "WorkerAssignmentAdmission") {
		t.Fatalf("memory queue accepted worker assignment admission: %v", err)
	}
}
