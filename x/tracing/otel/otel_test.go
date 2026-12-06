package otel_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/x/tracing"
	oteltrace "github.com/threads3/threads3/x/tracing/otel"
)

func TestExporterWritesGenAISpan(t *testing.T) {
	var payload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			t.Errorf("path %s", r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
	}))
	defer srv.Close()
	ex := oteltrace.New(oteltrace.Config{Endpoint: srv.URL, Service: "svc"})
	now := time.Now()
	events := []tracing.Event{
		{Type: tracing.EventStart, Kind: agent.KindModel, Name: "p:m", TraceID: strings32('1'), SpanID: strings16('2'), Start: now},
		{Type: tracing.EventEnd, Kind: agent.KindModel, Name: "p:m", TraceID: strings32('1'), SpanID: strings16('2'), End: now.Add(time.Millisecond), Usage: &schema.Usage{InputTokens: 3, OutputTokens: 2}, Attrs: map[string]any{"threads3.model.max_output_tokens": 64, "threads3.model.finish_reasons": []string{"end_turn"}, "threads3.model.response_id": "msg"}},
	}
	if err := ex.Export(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	rs := payload["resourceSpans"].([]any)[0].(map[string]any)
	sp := rs["scopeSpans"].([]any)[0].(map[string]any)["spans"].([]any)[0].(map[string]any)
	if sp["name"] != "chat m" || sp["kind"] != float64(3) {
		t.Fatalf("span %+v", sp)
	}
	attrs := sp["attributes"].([]any)
	found := map[string]any{}
	for _, a := range attrs {
		m := a.(map[string]any)
		found[m["key"].(string)] = m["value"]
	}
	if found["gen_ai.operation.name"].(map[string]any)["stringValue"] != "chat" {
		t.Fatalf("attrs %+v", found)
	}
	if found["gen_ai.usage.input_tokens"].(map[string]any)["intValue"] != "3" {
		t.Fatalf("usage attrs %+v", found)
	}
	if found["gen_ai.request.max_tokens"].(map[string]any)["intValue"] != "64" || found["gen_ai.response.id"].(map[string]any)["stringValue"] != "msg" {
		t.Fatalf("genai attrs %+v", found)
	}
	arr := found["gen_ai.response.finish_reasons"].(map[string]any)["arrayValue"].(map[string]any)["values"].([]any)
	if len(arr) != 1 || arr[0].(map[string]any)["stringValue"] != "end_turn" {
		t.Fatalf("finish reasons %+v", arr)
	}
}

func strings32(c rune) string {
	b := make([]rune, 32)
	for i := range b {
		b[i] = c
	}
	return string(b)
}
func strings16(c rune) string {
	b := make([]rune, 16)
	for i := range b {
		b[i] = c
	}
	return string(b)
}

func TestFromEnvUsesTraceSpecificEndpointUnchanged(t *testing.T) {
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
	}))
	defer srv.Close()
	full := srv.URL + "/v1/traces/"
	ex := oteltrace.FromEnvFunc(func(key string) string {
		if key == "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" {
			return full
		}
		return ""
	}, "svc")
	if ex == nil {
		t.Fatal("nil exporter")
	}
	now := time.Now()
	events := []tracing.Event{{Type: tracing.EventEnd, Kind: agent.KindTool, Name: "lookup", TraceID: strings32('1'), SpanID: strings16('2'), Start: now, End: now}}
	if err := ex.Export(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	if path != "/v1/traces/" {
		t.Fatalf("path %q", path)
	}
}

func TestExporterCarriesInputFromStartEvent(t *testing.T) {
	var payload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&payload)
	}))
	defer srv.Close()
	ex := oteltrace.New(oteltrace.Config{Endpoint: srv.URL})
	now := time.Now()
	events := []tracing.Event{
		{Type: tracing.EventStart, Kind: agent.KindModel, Name: "p:m", TraceID: strings32('1'), SpanID: strings16('2'), Start: now, Input: map[string]any{"prompt": "secret"}},
		{Type: tracing.EventEnd, Kind: agent.KindModel, Name: "p:m", TraceID: strings32('1'), SpanID: strings16('2'), End: now.Add(time.Millisecond), Input: map[string]any{"prompt": "secret"}},
	}
	if err := ex.Export(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	rs := payload["resourceSpans"].([]any)[0].(map[string]any)
	sp := rs["scopeSpans"].([]any)[0].(map[string]any)["spans"].([]any)[0].(map[string]any)
	for _, a := range sp["attributes"].([]any) {
		m := a.(map[string]any)
		if m["key"] == "gen_ai.input.messages" {
			return
		}
	}
	t.Fatalf("input attr missing %+v", sp)
}
