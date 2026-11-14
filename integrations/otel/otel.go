// Package otel exports engine events as OTLP/HTTP JSON spans (no OTel SDK —
// the wire format is written by hand). One trace per run: a root `run` span
// plus child `model`, `tool`, `approval` and child-run spans assembled from
// persisted events. Without the engine, Exporter.Middleware traces an
// agentkit / deep agent directly (GenAI semantic conventions). Attributes carry names, ids, sizes and token counts only
// — never tool inputs/results or message text.
package otel

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/schema"
)

// Exporter turns engine events into OTLP spans and posts them to an
// OTLP/HTTP collector. Use Start to wire it to an engine's EventSink.
type Exporter struct {
	endpoint string // POST {endpoint}/v1/traces
	headers  map[string]string
	service  string
	client   *http.Client

	mu      sync.Mutex
	closed  bool
	traces  map[string]*trace // runID → in-flight trace
	pending []span            // completed spans awaiting send
	dropped int64
	queue   chan batch
	done    chan struct{}
	wg      sync.WaitGroup
}

type batch struct{ spans []span }

// trace tracks one run's open spans. Run/task/tool/approval/child spans
// are opened/closed by event type; tool spans map callID → index.
type trace struct {
	id     string // trace id (from run id)
	rootID string // root span id
	start  time.Time
	agent  string
	open   map[string]*openSpan // key → span (tool:<callID>, approval:<callID>, child:<runID>, model:<turn>)
	done   bool
}

type openSpan struct {
	s span
}

// Config comes from env:
//
//	OTEL_EXPORTER_OTLP_ENDPOINT / OTEL_EXPORTER_OTLP_TRACES_ENDPOINT
//	OTEL_EXPORTER_OTLP_HEADERS (k=v,k=v — values are secrets, never logged)
//	OTEL_SERVICE_NAME (default "threads3")
func FromEnv(service string) (*Exporter, error) { return FromEnvFunc(os.Getenv, service) }

// FromEnvFunc is FromEnv reading the variables through getenv.
func FromEnvFunc(getenv func(string) string, service string) (*Exporter, error) {
	ep := getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
	if ep == "" {
		ep = getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	}
	if ep == "" {
		return nil, nil // disabled
	}
	ep = strings.TrimSuffix(ep, "/")
	if service == "" {
		service = getenv("OTEL_SERVICE_NAME")
	}
	if service == "" {
		service = "threads3"
	}
	var headers map[string]string
	if hs := getenv("OTEL_EXPORTER_OTLP_HEADERS"); hs != "" {
		headers = map[string]string{}
		for _, kv := range strings.Split(hs, ",") {
			kv = strings.TrimSpace(kv)
			if i := strings.IndexByte(kv, '='); i > 0 {
				headers[kv[:i]] = kv[i+1:]
			}
		}
	}
	return New(ep, headers, service), nil
}

// New builds an exporter posting to {endpoint}/v1/traces.
func New(endpoint string, headers map[string]string, service string) *Exporter {
	e := &Exporter{
		endpoint: endpoint,
		headers:  headers,
		service:  service,
		client:   &http.Client{Timeout: 15 * time.Second},
		traces:   map[string]*trace{},
		queue:    make(chan batch, 8),
		done:     make(chan struct{}),
	}
	e.wg.Add(1)
	go e.sender()
	return e
}

// Sink returns an engine EventSink func: call engine config
// EventSink = exporter.Sink().
func (e *Exporter) Sink() func(scope string, ev schema.Event) {
	return func(_ string, ev schema.Event) { e.event(ev) }
}

// Dropped counts spans dropped because the send queue was full.
func (e *Exporter) Dropped() int64 { e.mu.Lock(); defer e.mu.Unlock(); return e.dropped }

// Close flushes pending spans (≤ 5 s) and stops the sender.
func (e *Exporter) Close() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	e.sendLocked()
	close(e.queue)
	e.mu.Unlock()
	done := make(chan struct{})
	go func() { e.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
}

// event translates one engine event into span opens/closes.
func (e *Exporter) event(ev schema.Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	tr := e.traces[ev.RunID]
	if tr == nil {
		tr = &trace{id: traceID(ev.RunID), rootID: spanID(ev.RunID, "run"), open: map[string]*openSpan{}}
		e.traces[ev.RunID] = tr
	}
	var data map[string]any
	_ = json.Unmarshal(ev.Data, &data)
	at := ev.OccurredAt
	if at.IsZero() {
		at = time.Now()
	}
	switch ev.Type {
	case schema.EventRunCreated:
		tr.start = at
		if s, _ := data["agent"].(string); s != "" {
			tr.agent = s
		}
	case schema.EventMessageCompleted:
		// one span per model call: keyed by the reply's message id
		key := "model:" + str(data["message_id"])
		name := "chat"
		if m, _ := data["model"].(string); m != "" {
			name = "chat " + m
		}
		attrs := map[string]any{"gen_ai.operation.name": "chat", "gen_ai.request.model": data["model"],
			"gen_ai.response.id": data["message_id"]}
		if sr, _ := data["stop_reason"].(string); sr != "" {
			attrs["gen_ai.response.finish_reasons"] = []string{sr}
		}
		if u, _ := data["usage"].(map[string]any); u != nil {
			attrs["gen_ai.usage.input_tokens"] = u["input_tokens"]
			attrs["gen_ai.usage.output_tokens"] = u["output_tokens"]
			if v, ok := u["cache_read_tokens"]; ok {
				attrs["gen_ai.usage.cache_read.input_tokens"] = v
			}
			if v, ok := u["cache_write_tokens"]; ok {
				attrs["gen_ai.usage.cache_creation.input_tokens"] = v
			}
		}
		if f, _ := data["fallback_from"].(string); f != "" {
			attrs["threads3.fallback_from"] = f
			attrs["threads3.fallback_reason"] = data["fallback_reason"]
		}
		sp := span{TraceID: tr.id, SpanID: spanID(ev.RunID, key), ParentID: tr.rootID, Name: name,
			Start: at.Add(-time.Duration(fnum(data["duration_ms"])) * time.Millisecond), End: at, Attrs: attrs}
		e.finish(tr, key, sp)
	case schema.EventToolProposed:
		key := "tool:" + str(data["call_id"])
		name := "execute_tool"
		if n, _ := data["name"].(string); n != "" {
			name = "execute_tool " + n
		}
		tr.open[key] = &openSpan{s: span{TraceID: tr.id, SpanID: spanID(ev.RunID, key), ParentID: tr.rootID,
			Name: name, Start: at, Attrs: map[string]any{"gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": data["name"],
				"gen_ai.tool.call.id": data["call_id"], "threads3.tool.name": data["name"], "threads3.tool.effect": data["effect"]}}}
	case schema.EventToolCompleted:
		key := "tool:" + str(data["call_id"])
		if o := tr.open[key]; o != nil {
			o.s.End = at
			if ie, _ := data["is_error"].(bool); ie {
				o.s.Status = "error"
				o.s.Attrs["threads3.tool.error"] = true
			}
			e.finish(tr, key, o.s)
		}
	case schema.EventChildStarted:
		// child run as a child span of the parent's `task` tool span.
		key := "child:" + str(data["call_id"])
		parent := tr.rootID
		if o := tr.open["tool:"+str(data["call_id"])]; o != nil {
			parent = o.s.SpanID
		}
		tr.open[key] = &openSpan{s: span{TraceID: tr.id, SpanID: spanID(ev.RunID, key), ParentID: parent,
			Name: "child " + str(data["agent"]), Start: at,
			Attrs: map[string]any{"threads3.child.run_id": data["run_id"], "threads3.child.call_id": data["call_id"]}}}
	case schema.EventChildCompleted:
		key := "child:" + str(data["call_id"])
		if o := tr.open[key]; o != nil {
			o.s.End = at
			if st, _ := data["status"].(string); st == "failed" || st == "cancelled" {
				o.s.Status = "error"
			}
			e.finish(tr, key, o.s)
		}
	case schema.EventApprovalRequested:
		key := "approval:" + str(data["call_id"])
		tr.open[key] = &openSpan{s: span{TraceID: tr.id, SpanID: spanID(ev.RunID, key), ParentID: tr.rootID,
			Name: "approval wait", Start: at, Attrs: map[string]any{"threads3.tool.name": data["name"], "threads3.policy.class": data["class"]}}}
	case schema.EventApprovalResolved: // close the approval wait if open
		key := "approval:" + str(data["call_id"])
		if o := tr.open[key]; o != nil {
			o.s.End = at
			e.finish(tr, key, o.s)
		}
	case schema.EventGraphNodeStarted:
		key := "graph:" + str(data["step_key"])
		tr.open[key] = &openSpan{s: span{TraceID: tr.id, SpanID: spanID(ev.RunID, key), ParentID: tr.rootID,
			Name: "node " + str(data["node"]), Start: at,
			Attrs: map[string]any{"threads3.graph.node": data["node"], "threads3.graph.step_key": data["step_key"], "threads3.graph.branch": data["branch"]}}}
	case schema.EventGraphNodeCompleted:
		key := "graph:" + str(data["step_key"])
		o := tr.open[key]
		if o == nil { // started before the exporter saw the run
			o = &openSpan{s: span{TraceID: tr.id, SpanID: spanID(ev.RunID, key), ParentID: tr.rootID, Name: "node " + str(data["node"]),
				Start: at, Attrs: map[string]any{"threads3.graph.node": data["node"], "threads3.graph.step_key": data["step_key"]}}}
		}
		o.s.End = at
		if st, _ := data["status"].(string); st == "failed" {
			o.s.Status = "error"
			o.s.Attrs["threads3.graph.error"] = data["error"]
		}
		e.finish(tr, key, o.s)
	case schema.EventContextCompacting:
		tr.open["compact"] = &openSpan{s: span{TraceID: tr.id, SpanID: spanID(ev.RunID, fmt.Sprintf("compact:%v", data["context_start_seq"])),
			ParentID: tr.rootID, Name: "context compaction", Start: at, Attrs: map[string]any{"threads3.context.est_tokens": data["est_tokens"]}}}
	case schema.EventContextCompacted:
		if o := tr.open["compact"]; o != nil {
			o.s.End = at
			o.s.Attrs["threads3.context.est_tokens_after"] = data["est_tokens_after"]
			e.finish(tr, "compact", o.s)
		}
	case schema.EventRunFinished:
		st, _ := data["status"].(string)
		root := span{TraceID: tr.id, SpanID: tr.rootID, Name: "run " + tr.agent,
			Start: tr.start, End: at, Attrs: map[string]any{"threads3.run.id": ev.RunID, "threads3.task.id": ev.TaskID, "threads3.run.status": st}}
		if st == "failed" || st == "cancelled" {
			root.Status = "error"
			root.Attrs["threads3.run.error"] = data["error"]
		}
		e.finish(tr, "", root)
		tr.done = true
		delete(e.traces, ev.RunID)
	}
	// child run: an event whose run id differs from the event's task
	// run — a `task` tool span carries it as parent.
}

func (e *Exporter) finish(tr *trace, key string, sp span) {
	e.pending = append(e.pending, sp)
	if key != "" {
		delete(tr.open, key)
	}
	if len(e.pending) >= 512 {
		e.sendLocked()
	}
}

func (e *Exporter) sendLocked() {
	if len(e.pending) == 0 {
		return
	}
	b := batch{spans: e.pending}
	e.pending = nil
	select {
	case e.queue <- b:
	default:
		e.dropped += int64(len(b.spans))
	}
}

func (e *Exporter) sender() {
	defer e.wg.Done()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case b, ok := <-e.queue:
			if !ok {
				return
			}
			if len(b.spans) == 0 {
				continue
			}
			e.post(b.spans)
		case <-tick.C:
			e.mu.Lock()
			e.sendLocked()
			e.mu.Unlock()
		}
	}
}

// post sends spans as an OTLP/HTTP JSON ExportTraceServiceRequest with
// retry on 429/5xx (3 attempts, backoff).
func (e *Exporter) post(spans []span) {
	body, _ := json.Marshal(map[string]any{
		"resourceSpans": []any{map[string]any{
			"resource":   map[string]any{"attributes": []any{map[string]any{"key": "service.name", "value": map[string]any{"stringValue": e.service}}}},
			"scopeSpans": []any{map[string]any{"scope": map[string]any{"name": "threads3"}, "spans": spansToOTLP(spans)}},
		}},
	})
	for attempt := 0; attempt < 3; attempt++ {
		req, _ := http.NewRequest("POST", e.endpoint+"/v1/traces", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		for k, v := range e.headers {
			req.Header.Set(k, v)
		}
		resp, err := e.client.Do(req)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode < 400 {
				return
			}
			if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
				return
			}
		}
		time.Sleep(time.Duration(200*(1<<attempt)) * time.Millisecond)
	}
}

// --- wire types ---

type span struct {
	TraceID, SpanID, ParentID, Name string
	Start, End                      time.Time
	Status                          string
	Attrs                           map[string]any
	Kind                            int // OTLP SpanKind (0 = server, the engine spans)
}

// OTLP span kinds of the library-mode spans.
const (
	kindInternal = 1
	kindClient   = 3
)

func traceID(runID string) string {
	sum := sha256.Sum256([]byte("threads3-trace:" + runID))
	return hex.EncodeToString(sum[:16])
}
func spanID(runID, key string) string {
	sum := sha256.Sum256([]byte("threads3-span:" + runID + ":" + key))
	return hex.EncodeToString(sum[:8])
}
func str(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}
func fnum(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case int:
		return float64(n)
	}
	return 0
}

// spansToOTLP converts internal spans to the OTLP JSON shape.
func spansToOTLP(in []span) []any {
	out := make([]any, 0, len(in))
	for _, s := range in {
		attrs := make([]any, 0, len(s.Attrs))
		for k, v := range s.Attrs {
			attrs = append(attrs, map[string]any{"key": k, "value": attrValue(v)})
		}
		kind := s.Kind
		if kind == 0 {
			kind = 2 // SPAN_KIND_SERVER
		}
		out = append(out, map[string]any{
			"traceId":           s.TraceID,
			"spanId":            s.SpanID,
			"parentSpanId":      s.ParentID,
			"name":              s.Name,
			"kind":              kind,
			"startTimeUnixNano": fmt.Sprint(s.Start.UnixNano()),
			"endTimeUnixNano":   fmt.Sprint(s.End.UnixNano()),
			"attributes":        attrs,
			"status":            map[string]any{"code": map[bool]int{true: 2, false: 1}[s.Status == "error"]},
		})
	}
	return out
}
func attrValue(v any) map[string]any {
	switch x := v.(type) {
	case string:
		return map[string]any{"stringValue": x}
	case int, int64:
		return map[string]any{"intValue": fmt.Sprint(x)}
	case float64:
		if x == float64(int64(x)) { // JSON numbers (token counts) decode as float64
			return map[string]any{"intValue": fmt.Sprint(int64(x))}
		}
		return map[string]any{"doubleValue": x}
	case bool:
		return map[string]any{"boolValue": x}
	case []string:
		vals := make([]any, len(x))
		for i, s := range x {
			vals[i] = map[string]any{"stringValue": s}
		}
		return map[string]any{"arrayValue": map[string]any{"values": vals}}
	}
	return map[string]any{"stringValue": fmt.Sprint(v)}
}
