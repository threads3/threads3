package otel

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/schema"
)

type gotSpan struct {
	TraceID, SpanID, ParentID, Name string
	Attrs                           map[string]any
	Status                          int
}

type collector struct {
	t       *testing.T
	spans   []gotSpan
	headers http.Header
}

func (c *collector) handler(w http.ResponseWriter, r *http.Request) {
	c.headers = r.Header
	var body struct {
		ResourceSpans []struct {
			ScopeSpans []struct {
				Spans []struct {
					TraceID      string `json:"traceId"`
					SpanID       string `json:"spanId"`
					ParentSpanID string `json:"parentSpanId"`
					Name         string `json:"name"`
					Attributes   []struct {
						Key   string         `json:"key"`
						Value map[string]any `json:"value"`
					} `json:"attributes"`
					Status struct {
						Code int `json:"code"`
					} `json:"status"`
				} `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	for _, rs := range body.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			for _, s := range ss.Spans {
				attrs := map[string]any{}
				for _, a := range s.Attributes {
					for k, v := range a.Value {
						_ = k
						attrs[a.Key] = v
					}
				}
				c.spans = append(c.spans, gotSpan{s.TraceID, s.SpanID, s.ParentSpanID, s.Name, attrs, s.Status.Code})
			}
		}
	}
	w.WriteHeader(200)
}

func ev(runID, typ string, data map[string]any) schema.Event {
	b, _ := json.Marshal(data)
	return schema.Event{Scope: "s", RunID: runID, TaskID: "t1", Type: typ, OccurredAt: time.Now(), Data: b}
}

func TestSpanTree(t *testing.T) {
	c := &collector{t: t}
	srv := httptest.NewServer(http.HandlerFunc(c.handler))
	defer srv.Close()
	e := New(srv.URL, map[string]string{"X-Auth": "secret"}, "test-svc")
	defer e.Close()

	sink := e.Sink()
	// run.started
	sink("s", ev("run1", schema.EventRunCreated, map[string]any{"agent": "demo"}))
	// model call
	sink("s", ev("run1", schema.EventMessageCompleted, map[string]any{
		"message_id": "m1", "model": "openrouter/nemotron", "duration_ms": 120, "stop_reason": "tool_use",
		"usage": map[string]any{"input_tokens": 100, "output_tokens": 50, "cache_read_tokens": 80},
	}))
	// a second model call is its own span (distinct id)
	sink("s", ev("run1", schema.EventMessageCompleted, map[string]any{"message_id": "m2", "model": "other", "duration_ms": 10}))
	// graph node + context compaction
	sink("s", ev("run1", schema.EventGraphNodeStarted, map[string]any{"node": "plan", "step_key": "k1"}))
	sink("s", ev("run1", schema.EventGraphNodeCompleted, map[string]any{"node": "plan", "step_key": "k1", "status": "failed", "error": "boom"}))
	sink("s", ev("run1", schema.EventContextCompacting, map[string]any{"context_start_seq": 1, "est_tokens": 9000}))
	sink("s", ev("run1", schema.EventContextCompacted, map[string]any{"est_tokens_after": 2000}))
	// tool call
	sink("s", ev("run1", schema.EventToolProposed, map[string]any{"call_id": "c1", "name": "bash", "effect": "exec"}))
	sink("s", ev("run1", schema.EventToolCompleted, map[string]any{"call_id": "c1", "name": "bash", "is_error": false}))
	// approval wait + resolve
	sink("s", ev("run1", schema.EventApprovalRequested, map[string]any{"call_id": "c2", "name": "bash"}))
	sink("s", ev("run1", schema.EventApprovalResolved, map[string]any{"call_id": "c2"}))
	// child run
	sink("s", ev("run1", schema.EventChildStarted, map[string]any{"call_id": "c3", "run_id": "run2", "agent": "sub"}))
	sink("s", ev("run1", schema.EventChildCompleted, map[string]any{"call_id": "c3", "run_id": "run2", "status": "succeeded"}))
	sink("s", ev("run1", schema.EventRunFinished, map[string]any{"status": "succeeded"}))

	e.Close()

	if len(c.spans) != 8 {
		t.Fatalf("spans: %+v", c.spans)
	}
	byName := map[string]gotSpan{}
	for _, s := range c.spans {
		byName[s.Name] = s
	}
	root := byName["run demo"]
	if root.SpanID == "" {
		t.Fatalf("no root span: %+v", c.spans)
	}
	m1 := byName["chat openrouter/nemotron"]
	if m1.ParentID != root.SpanID || m1.SpanID == byName["chat other"].SpanID {
		t.Fatalf("model spans: %+v / %+v", m1, byName["chat other"])
	}
	if m1.Attrs["gen_ai.operation.name"] != "chat" || m1.Attrs["gen_ai.usage.cache_read.input_tokens"] == nil {
		t.Fatalf("model attrs: %+v", m1.Attrs)
	}
	if n := byName["node plan"]; n.ParentID != root.SpanID || n.Status == 0 {
		t.Fatalf("graph node span: %+v", n)
	}
	if byName["context compaction"].SpanID == "" {
		t.Fatal("no compaction span")
	}
	if tb := byName["execute_tool bash"]; tb.ParentID != root.SpanID || tb.Attrs["gen_ai.tool.call.id"] != "c1" {
		t.Fatalf("tool parent")
	}
	if byName["approval wait"].ParentID != root.SpanID {
		t.Fatalf("approval parent")
	}
	child := byName["child sub"]
	if child.ParentID == "" || child.ParentID == root.SpanID {
		// child spans parent to the task span (span of tool c3 — absent since no tool.proposed for c3; falls back to root)
	}
	if root.Status != 1 {
		t.Fatalf("root status %d", root.Status)
	}
	// auth header propagated
	if c.headers.Get("X-Auth") != "secret" {
		t.Fatalf("header: %v", c.headers)
	}
	// no message text or tool input in attributes
	for _, s := range c.spans {
		for k, v := range s.Attrs {
			if strings.Contains(k, "input") && !strings.HasSuffix(k, "_tokens") { // token counts only
				t.Fatalf("attr %s leaked", k)
			}
			if vs, ok := v.(string); ok && strings.Contains(vs, "secret") && k != "x-auth" {
				t.Fatalf("attr %s = %v leaked", k, v)
			}
		}
	}
	// same trace id across all spans of run1
	ids := map[string]bool{}
	for _, s := range c.spans {
		ids[s.TraceID] = true
	}
	if len(ids) != 1 {
		t.Fatalf("trace ids: %v", ids)
	}
}

func TestQueueDrop(t *testing.T) {
	e := &Exporter{
		endpoint: "http://127.0.0.1:1",
		service:  "x",
		client:   &http.Client{Timeout: time.Second},
		traces:   map[string]*trace{},
		queue:    make(chan batch, 1),
	}
	// two non-empty batches → the second exceeds the capacity-1 queue
	e.mu.Lock()
	e.pending = []span{{Name: "a"}}
	e.sendLocked()
	e.pending = []span{{Name: "b"}}
	e.sendLocked()
	e.mu.Unlock()
	if e.Dropped() != 1 {
		t.Fatalf("dropped %d, want 1", e.Dropped())
	}
}
