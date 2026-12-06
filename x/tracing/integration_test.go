package tracing_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/x/tracing"
)

func TestAgentExportsCorrelatedModelAndToolEvents(t *testing.T) {
	ex := &memExporter{}
	h := tracing.NewHandler(tracing.HandlerConfig{Exporter: ex, BatchSize: 100, FlushInterval: time.Hour})
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil })
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}}, {Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}}}})
	a, err := agent.New(agent.Config{Model: fm, Store: log.NewMemory(), Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.WithCallbacks(h)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(context.Background(), "trace", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	h.Close()
	ex.mu.Lock()
	defer ex.mu.Unlock()
	var root, modelEnd, toolEnd *tracing.Event
	for i := range ex.events {
		e := &ex.events[i]
		if e.Kind == agent.KindAgent && e.Type == tracing.EventStart {
			root = e
		}
		if e.Kind == agent.KindModel && e.Type == tracing.EventEnd {
			modelEnd = e
		}
		if e.Kind == agent.KindTool && e.Type == tracing.EventEnd {
			toolEnd = e
		}
	}
	if root == nil || modelEnd == nil || toolEnd == nil {
		t.Fatalf("missing events %+v", ex.events)
	}
	if modelEnd.TraceID != root.TraceID || toolEnd.TraceID != root.TraceID {
		t.Fatalf("bad traces root=%+v model=%+v tool=%+v", root, modelEnd, toolEnd)
	}
	byID := map[string]*tracing.Event{}
	for i := range ex.events {
		byID[ex.events[i].SpanID] = &ex.events[i]
	}
	reachesRoot := func(e *tracing.Event) bool {
		for i := 0; e != nil && i < 20; i++ {
			if e.ParentID == root.SpanID {
				return true
			}
			e = byID[e.ParentID]
		}
		return false
	}
	if !reachesRoot(modelEnd) || !reachesRoot(toolEnd) {
		t.Fatalf("model/tool not under agent root root=%+v model=%+v tool=%+v", root, modelEnd, toolEnd)
	}
	for _, e := range ex.events {
		if e.Input != nil || e.Output != nil {
			t.Fatalf("payload not redacted %+v", e)
		}
	}
}
