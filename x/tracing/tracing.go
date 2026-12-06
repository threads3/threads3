// Package tracing provides the shared asynchronous plumbing for agent
// execution tracing exporters.
package tracing

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

// EventType is one point in a span's lifecycle.
type EventType string

const (
	EventStart  EventType = "start"
	EventEnd    EventType = "end"
	EventError  EventType = "error"
	EventStream EventType = "stream"
)

// SpanRef is one ancestor in a trace span chain. SpanPath order is root-first
// and includes the current span as its last element.
type SpanRef struct {
	SpanID string    `json:"span_id"`
	Start  time.Time `json:"start"`
}

// Event is the vendor-neutral trace event exported in batches. Input, Output
// and Chunk are nil unless HandlerConfig.IncludeContent is true; metadata and
// usage are always retained.
type Event struct {
	Type      EventType      `json:"type"`
	Kind      agent.Kind     `json:"kind"`
	Name      string         `json:"name"`
	Thread    string         `json:"thread,omitempty"`
	Path      []string       `json:"path,omitempty"`
	StepKey   string         `json:"step_key,omitempty"`
	TraceID   string         `json:"trace_id"`
	SpanID    string         `json:"span_id"`
	ParentID  string         `json:"parent_span_id,omitempty"`
	SpanPath  []SpanRef      `json:"span_path,omitempty"`
	Start     time.Time      `json:"start"`
	End       time.Time      `json:"end,omitempty"`
	Error     string         `json:"error,omitempty"`
	ErrorType string         `json:"error_type,omitempty"`
	Input     any            `json:"input,omitempty"`
	Output    any            `json:"output,omitempty"`
	Chunk     any            `json:"chunk,omitempty"`
	Usage     *schema.Usage  `json:"usage,omitempty"`
	Attrs     map[string]any `json:"attrs,omitempty"`
}

// Exporter consumes one batch. Errors are logged nowhere and never affect
// the agent; exporters may retry internally.
type Exporter interface {
	Export(ctx context.Context, events []Event) error
}

// ExporterFunc adapts a function to Exporter.
type ExporterFunc func(context.Context, []Event) error

func (f ExporterFunc) Export(ctx context.Context, events []Event) error { return f(ctx, events) }

// HandlerConfig configures a Handler.
type HandlerConfig struct {
	Exporter       Exporter
	SampleRate     float64
	IncludeContent bool
	BatchSize      int
	FlushInterval  time.Duration
	QueueSize      int
}

type spanState struct {
	trace, span, parent string
	start               time.Time
	sampled             bool
	input               any
	lineage             []SpanRef
	metadata            map[string]any
}
type spanKey struct{ h *Handler }

// Handler is an agent.Handler that correlates agent/model/tool spans and
// exports them asynchronously in batches.
type Handler struct {
	cfg       HandlerConfig
	ch        chan Event
	done      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	droppedMu sync.Mutex
	dropped   int64
}

// NewHandler starts the asynchronous exporter. A nil exporter discards events.
func NewHandler(cfg HandlerConfig) *Handler {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 1
	}
	if cfg.SampleRate > 1 {
		cfg.SampleRate = 1
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 64
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 2 * time.Second
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 1024
	}
	h := &Handler{cfg: cfg, ch: make(chan Event, cfg.QueueSize), done: make(chan struct{})}
	h.wg.Add(1)
	go h.run()
	return h
}

// Dropped counts events dropped because the asynchronous queue was full.
func (h *Handler) Dropped() int64 { h.droppedMu.Lock(); defer h.droppedMu.Unlock(); return h.dropped }

func (h *Handler) run() {
	defer h.wg.Done()
	buf := make([]Event, 0, h.cfg.BatchSize)
	tick := time.NewTicker(h.cfg.FlushInterval)
	defer tick.Stop()
	flush := func() {
		if len(buf) == 0 || h.cfg.Exporter == nil {
			buf = buf[:0]
			return
		}
		batch := append([]Event(nil), buf...)
		buf = buf[:0]
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		func() {
			defer func() { _ = recover() }()
			_ = h.cfg.Exporter.Export(ctx, batch)
		}()
		cancel()
	}
	for {
		select {
		case ev := <-h.ch:
			buf = append(buf, ev)
			if len(buf) >= h.cfg.BatchSize {
				flush()
			}
		case <-tick.C:
			flush()
		case <-h.done:
			for drained := false; !drained; {
				select {
				case ev := <-h.ch:
					buf = append(buf, ev)
				default:
					drained = true
				}
			}
			flush()
			return
		}
	}
}

// Close flushes queued events and stops the asynchronous worker. Events emitted
// after Close are discarded rather than panicking the agent.
func (h *Handler) Close() {
	h.closeOnce.Do(func() {
		close(h.done)
		h.wg.Wait()
	})
}

func (h *Handler) emit(ev Event) {
	select {
	case h.ch <- ev:
	default:
		h.droppedMu.Lock()
		h.dropped++
		h.droppedMu.Unlock()
	}
}

func randomID(bytesLen int) string {
	b := make([]byte, bytesLen)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func sampleByte() float64 {
	var b [1]byte
	_, _ = rand.Read(b[:])
	return float64(b[0]) / 255
}

func cloneAttrs(attrs map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range attrs {
		out[k] = v
	}
	return out
}

func baseAttrs(info agent.RunInfo) map[string]any {
	out := cloneAttrs(info.Attrs)
	out["threads3.kind"] = string(info.Kind)
	out["threads3.name"] = info.Name
	if info.Thread != "" {
		out["threads3.thread"] = info.Thread
	}
	if info.StepKey != "" {
		out["threads3.step_key"] = info.StepKey
	}
	return out
}

func inputMetadata(attrs map[string]any, input any) {
	switch req := input.(type) {
	case agent.ModelRequest:
		modelRequestMetadata(attrs, req)
	case *agent.ModelRequest:
		if req != nil {
			modelRequestMetadata(attrs, *req)
		}
	case agent.ToolCall:
		toolCallMetadata(attrs, req)
	case *agent.ToolCall:
		if req != nil {
			toolCallMetadata(attrs, *req)
		}
	}
}

func modelRequestMetadata(attrs map[string]any, req agent.ModelRequest) {
	if req.MaxOutputTokens != 0 {
		attrs["threads3.model.max_output_tokens"] = req.MaxOutputTokens
	}
	if req.Temperature != nil {
		attrs["threads3.model.temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		attrs["threads3.model.top_p"] = *req.TopP
	}
	if len(req.Stop) != 0 {
		attrs["threads3.model.stop_sequences"] = append([]string(nil), req.Stop...)
	}
	if req.ToolChoice != "" {
		attrs["threads3.model.tool_choice"] = req.ToolChoice
	}
}

func toolCallMetadata(attrs map[string]any, call agent.ToolCall) {
	if call.ID != "" {
		attrs["threads3.tool.call_id"] = call.ID
	}
}

func outputMetadata(attrs map[string]any, output any) {
	var msg *schema.Message
	switch resp := output.(type) {
	case agent.ModelResponse:
		msg = &resp.Message
	case *agent.ModelResponse:
		if resp != nil {
			msg = &resp.Message
		}
	}
	if msg == nil {
		return
	}
	if msg.ID != "" {
		attrs["threads3.model.response_id"] = msg.ID
	}
	if msg.Model != "" {
		attrs["threads3.model.response_model"] = msg.Model
	}
	if msg.StopReason != "" {
		attrs["threads3.model.finish_reasons"] = []string{msg.StopReason}
	}
}

// OnStart implements agent.Handler.
func (h *Handler) OnStart(ctx context.Context, info agent.RunInfo, input any) context.Context {
	key := spanKey{h}
	parent, _ := ctx.Value(key).(spanState)
	trace := parent.trace
	sampled := parent.sampled
	if trace == "" {
		trace = randomID(16)
		sampled = sampleByte() <= h.cfg.SampleRate
	}
	sp := spanState{trace: trace, span: randomID(8), parent: parent.span, start: time.Now(), sampled: sampled}
	sp.lineage = append(append([]SpanRef(nil), parent.lineage...), SpanRef{SpanID: sp.span, Start: sp.start})
	sp.metadata = map[string]any{}
	inputMetadata(sp.metadata, input)
	if h.cfg.IncludeContent {
		sp.input = input
	}
	if sampled {
		ev := Event{Type: EventStart, Kind: info.Kind, Name: info.Name, Thread: info.Thread, Path: append([]string(nil), info.Path...), StepKey: info.StepKey,
			TraceID: sp.trace, SpanID: sp.span, ParentID: sp.parent, SpanPath: append([]SpanRef(nil), sp.lineage...), Start: sp.start, Attrs: baseAttrs(info)}
		for k, v := range sp.metadata {
			ev.Attrs[k] = v
		}
		if h.cfg.IncludeContent {
			ev.Input = input
		}
		h.emit(ev)
	}
	return context.WithValue(ctx, key, sp)
}

func usageOf(v any) *schema.Usage {
	switch x := v.(type) {
	case agent.ModelResponse:
		if x.Message.Usage != nil {
			u := *x.Message.Usage
			return &u
		}
	case *agent.ModelResponse:
		if x != nil && x.Message.Usage != nil {
			u := *x.Message.Usage
			return &u
		}
	case *agent.Result:
		if x != nil && x.Usage != nil {
			u := *x.Usage
			return &u
		}
	case agent.Result:
		if x.Usage != nil {
			u := *x.Usage
			return &u
		}
	}
	return nil
}

func (h *Handler) finish(ctx context.Context, info agent.RunInfo, output any, err error, stream bool, chunk any) {
	sp, ok := ctx.Value(spanKey{h}).(spanState)
	if !ok || !sp.sampled || stream && !h.cfg.IncludeContent {
		return
	}
	now := time.Now()
	ev := Event{Kind: info.Kind, Name: info.Name, Thread: info.Thread, Path: append([]string(nil), info.Path...), StepKey: info.StepKey,
		TraceID: sp.trace, SpanID: sp.span, ParentID: sp.parent, SpanPath: append([]SpanRef(nil), sp.lineage...), Start: sp.start, End: now, Usage: usageOf(output), Attrs: baseAttrs(info)}
	for k, v := range sp.metadata {
		ev.Attrs[k] = v
	}
	outputMetadata(ev.Attrs, output)
	if info.Kind == agent.KindModel && ev.Usage != nil {
		if cost, ok := catalog.Cost(catalog.DefaultCatalog(), info.Name, *ev.Usage); ok {
			ev.Attrs["threads3.cost_usd"] = cost
		}
	}
	switch {
	case stream:
		ev.Type = EventStream
		if h.cfg.IncludeContent {
			ev.Chunk = chunk
		}
	case err != nil:
		ev.Type = EventError
		if h.cfg.IncludeContent {
			ev.Input = sp.input
			ev.Error = err.Error()
		} else {
			ev.Error = "<redacted>"
		}
		ev.ErrorType = string(schema.CodeOf(err))
	default:
		ev.Type = EventEnd
		if h.cfg.IncludeContent {
			ev.Input = sp.input
			ev.Output = output
		}
	}
	h.emit(ev)
}

// OnEnd implements agent.Handler.
func (h *Handler) OnEnd(ctx context.Context, info agent.RunInfo, output any) {
	h.finish(ctx, info, output, nil, false, nil)
}

// OnError implements agent.Handler.
func (h *Handler) OnError(ctx context.Context, info agent.RunInfo, err error) {
	h.finish(ctx, info, nil, err, false, nil)
}

// OnStream implements agent.Handler.
func (h *Handler) OnStream(ctx context.Context, info agent.RunInfo, chunk any) {
	h.finish(ctx, info, nil, nil, true, chunk)
}
