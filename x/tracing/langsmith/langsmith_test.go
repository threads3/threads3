package langsmith_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/x/tracing"
	"github.com/threads3/threads3/x/tracing/langsmith"
)

func TestExportMapsRunTree(t *testing.T) {
	var payload map[string]any
	var key string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key = r.Header.Get("x-api-key")
		if r.URL.Path != "/api/v1/runs/batch" {
			t.Errorf("path %s", r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
	}))
	defer srv.Close()
	ex := langsmith.New(langsmith.Config{Endpoint: srv.URL, APIKey: "secret", Project: "proj"})
	now := time.Now()
	err := ex.Export(context.Background(), []tracing.Event{{Type: tracing.EventEnd, Kind: agent.KindTool, Name: "lookup", TraceID: "tr", SpanID: "sp", ParentID: "root", Start: now, End: now.Add(time.Millisecond)}})
	if err != nil {
		t.Fatal(err)
	}
	if key != "secret" {
		t.Fatalf("key %q", key)
	}
	patch := payload["patch"].([]any)[0].(map[string]any)
	if patch["run_type"] != "tool" || len(patch["trace_id"].(string)) != 36 || len(patch["parent_run_id"].(string)) != 36 || patch["session_name"] != "proj" {
		t.Fatalf("run %+v", patch)
	}
}

func TestRunTreeUsesDottedOrderAndRootTraceID(t *testing.T) {
	var payload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&payload)
	}))
	defer srv.Close()
	ex := langsmith.New(langsmith.Config{Endpoint: srv.URL})
	now := time.Now()
	events := []tracing.Event{
		{Type: tracing.EventStart, Kind: agent.KindAgent, Name: "agent", TraceID: "tr", SpanID: "rootspan", Start: now, SpanPath: []tracing.SpanRef{{SpanID: "rootspan", Start: now}}},
		{Type: tracing.EventStart, Kind: agent.KindTool, Name: "lookup", TraceID: "tr", SpanID: "toolspan", ParentID: "rootspan", Start: now.Add(time.Millisecond), SpanPath: []tracing.SpanRef{{SpanID: "rootspan", Start: now}, {SpanID: "toolspan", Start: now.Add(time.Millisecond)}}},
		{Type: tracing.EventEnd, Kind: agent.KindTool, Name: "lookup", TraceID: "tr", SpanID: "toolspan", ParentID: "rootspan", Start: now.Add(time.Millisecond), End: now.Add(2 * time.Millisecond), SpanPath: []tracing.SpanRef{{SpanID: "rootspan", Start: now}, {SpanID: "toolspan", Start: now.Add(time.Millisecond)}}},
	}
	if err := ex.Export(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	post := payload["post"].([]any)
	root := post[0].(map[string]any)
	child := post[1].(map[string]any)
	if root["id"] != root["trace_id"] {
		t.Fatalf("root id != trace id: %+v", root)
	}
	if root["dotted_order"] == "" || child["dotted_order"] == "" {
		t.Fatalf("missing dotted order root=%+v child=%+v", root, child)
	}
	if child["parent_run_id"] != root["id"] {
		t.Fatalf("child parent %+v root %+v", child, root)
	}
	if len(child["dotted_order"].(string)) <= len(root["dotted_order"].(string)) {
		t.Fatalf("child dotted order not nested: %+v", child)
	}
	patch := payload["patch"].([]any)[0].(map[string]any)
	if patch["dotted_order"] != child["dotted_order"] {
		t.Fatalf("patch dotted order %+v child %+v", patch, child)
	}
}

func TestLateChildUsesRecordedLineageAfterRootEnd(t *testing.T) {
	var payload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&payload)
	}))
	defer srv.Close()
	ex := langsmith.New(langsmith.Config{Endpoint: srv.URL})
	now := time.Now()
	lineage := []tracing.SpanRef{{SpanID: "rootspan", Start: now}, {SpanID: "toolspan", Start: now.Add(time.Second)}}
	events := []tracing.Event{
		{Type: tracing.EventEnd, Kind: agent.KindAgent, Name: "agent", TraceID: "tr", SpanID: "rootspan", Start: now, End: now.Add(time.Millisecond), SpanPath: lineage[:1]},
		{Type: tracing.EventStart, Kind: agent.KindTool, Name: "late", TraceID: "tr", SpanID: "toolspan", ParentID: "rootspan", Start: now.Add(time.Second), SpanPath: lineage},
	}
	if err := ex.Export(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	post := payload["post"].([]any)
	child := post[0].(map[string]any)
	patch := payload["patch"].([]any)[0].(map[string]any)
	if child["parent_run_id"] != patch["id"] {
		t.Fatalf("late child parent %+v root patch %+v", child, patch)
	}
	if child["dotted_order"].(string)[:len(patch["dotted_order"].(string))] != patch["dotted_order"].(string) {
		t.Fatalf("order child=%v parent=%v", child["dotted_order"], patch["dotted_order"])
	}
}
