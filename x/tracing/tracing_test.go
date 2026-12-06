package tracing_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/x/tracing"
)

type memExporter struct {
	mu     sync.Mutex
	events []tracing.Event
}

func (m *memExporter) Export(ctx context.Context, batch []tracing.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, batch...)
	return nil
}

func TestHandlerCorrelatesAndRedacts(t *testing.T) {
	ex := &memExporter{}
	h := tracing.NewHandler(tracing.HandlerConfig{Exporter: ex, BatchSize: 1})
	ctx := context.Background()
	info := agent.RunInfo{Kind: agent.KindAgent, Name: "a", Thread: "t"}
	ctx = h.OnStart(ctx, info, map[string]string{"secret": "content"})
	model := agent.RunInfo{Kind: agent.KindModel, Name: "m", Thread: "t"}
	ctx = h.OnStart(ctx, model, map[string]string{"secret": "request"})
	h.OnEnd(ctx, model, map[string]string{"secret": "response"})
	h.OnEnd(ctx, info, nil)
	h.Close()
	ex.mu.Lock()
	defer ex.mu.Unlock()
	if len(ex.events) != 4 {
		t.Fatalf("events %d %+v", len(ex.events), ex.events)
	}
	if ex.events[1].ParentID != ex.events[0].SpanID || ex.events[1].TraceID != ex.events[0].TraceID {
		t.Fatalf("bad correlation %+v", ex.events)
	}
	for _, e := range ex.events {
		if e.Input != nil || e.Output != nil {
			t.Fatalf("unredacted payload %+v", e)
		}
	}
}

type panicExporter struct{}

func (panicExporter) Export(context.Context, []tracing.Event) error { panic("boom") }

func TestExporterPanicAndLateEmitAreIsolated(t *testing.T) {
	h := tracing.NewHandler(tracing.HandlerConfig{Exporter: panicExporter{}, BatchSize: 1})
	ctx := h.OnStart(context.Background(), agent.RunInfo{Kind: agent.KindAgent, Name: "a"}, nil)
	h.OnEnd(ctx, agent.RunInfo{Kind: agent.KindAgent, Name: "a"}, nil)
	h.Close()
	h.OnEnd(ctx, agent.RunInfo{Kind: agent.KindAgent, Name: "a"}, nil)
}

func TestErrorMessagesAreRedactedByDefault(t *testing.T) {
	ex := &memExporter{}
	h := tracing.NewHandler(tracing.HandlerConfig{Exporter: ex, BatchSize: 1})
	info := agent.RunInfo{Kind: agent.KindModel, Name: "p:m"}
	ctx := h.OnStart(context.Background(), info, nil)
	h.OnError(ctx, info, errors.New("provider echoed prompt secret"))
	h.Close()
	ex.mu.Lock()
	defer ex.mu.Unlock()
	for _, ev := range ex.events {
		if ev.Type == tracing.EventError && ev.Error != "<redacted>" {
			t.Fatalf("unredacted error %q", ev.Error)
		}
	}
}

func TestTerminalEventsCarryOptedInInputAndSpanPath(t *testing.T) {
	ex := &memExporter{}
	h := tracing.NewHandler(tracing.HandlerConfig{Exporter: ex, BatchSize: 1, IncludeContent: true})
	root := agent.RunInfo{Kind: agent.KindAgent, Name: "a"}
	ctx := h.OnStart(context.Background(), root, "root-input")
	child := agent.RunInfo{Kind: agent.KindModel, Name: "p:m"}
	ctx = h.OnStart(ctx, child, "model-input")
	h.OnEnd(ctx, child, "model-output")
	h.Close()
	ex.mu.Lock()
	defer ex.mu.Unlock()
	var end *tracing.Event
	for i := range ex.events {
		if ex.events[i].Type == tracing.EventEnd {
			end = &ex.events[i]
		}
	}
	if end == nil || end.Input != "model-input" || end.Output != "model-output" {
		t.Fatalf("end event %+v", end)
	}
	if len(end.SpanPath) != 2 || end.SpanPath[1].SpanID != end.SpanID {
		t.Fatalf("span path %+v", end.SpanPath)
	}
}

func TestModelMetadataSurvivesContentRedaction(t *testing.T) {
	ex := &memExporter{}
	h := tracing.NewHandler(tracing.HandlerConfig{Exporter: ex, BatchSize: 1})
	temp := 0.3
	info := agent.RunInfo{Kind: agent.KindModel, Name: "p:m"}
	ctx := h.OnStart(context.Background(), info, agent.ModelRequest{MaxOutputTokens: 64, Temperature: &temp, Stop: []string{"END"}})
	h.OnEnd(ctx, info, agent.ModelResponse{Message: schema.Message{ID: "msg", Model: "m", StopReason: "end_turn"}})
	h.Close()
	ex.mu.Lock()
	defer ex.mu.Unlock()
	var start, end *tracing.Event
	for i := range ex.events {
		if ex.events[i].Type == tracing.EventStart {
			start = &ex.events[i]
		}
		if ex.events[i].Type == tracing.EventEnd {
			end = &ex.events[i]
		}
	}
	if start == nil || end == nil {
		t.Fatalf("events %+v", ex.events)
	}
	if start.Input != nil || start.Attrs["threads3.model.max_output_tokens"] != 64 || start.Attrs["threads3.model.temperature"] != temp {
		t.Fatalf("start %+v", start)
	}
	if end.Output != nil || end.Attrs["threads3.model.response_id"] != "msg" || end.Attrs["threads3.model.max_output_tokens"] != 64 {
		t.Fatalf("end %+v", end)
	}
}
