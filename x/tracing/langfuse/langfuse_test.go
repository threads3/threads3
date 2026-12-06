package langfuse_test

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
	"github.com/threads3/threads3/x/tracing/langfuse"
)

func TestExportMapsGenerationUsageAndCost(t *testing.T) {
	var payload map[string]any
	var user, pass string
	var ok bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok = r.BasicAuth()
		if r.URL.Path != "/api/public/ingestion" {
			t.Errorf("path %s", r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
	}))
	defer srv.Close()
	ex := langfuse.New(langfuse.Config{Endpoint: srv.URL, PublicKey: "pk", SecretKey: "sk"})
	now := time.Now()
	err := ex.Export(context.Background(), []tracing.Event{{Type: tracing.EventEnd, Kind: agent.KindModel, Name: "anthropic:claude", TraceID: "tr", SpanID: "sp", Start: now, End: now.Add(time.Millisecond), Usage: &schema.Usage{InputTokens: 2, OutputTokens: 3, Known: true}, Attrs: map[string]any{"threads3.cost_usd": .01}}})
	if err != nil {
		t.Fatal(err)
	}
	if !ok || user != "pk" || pass != "sk" {
		t.Fatalf("auth %q", user)
	}
	batch := payload["batch"].([]any)
	var gen map[string]any
	for _, item := range batch {
		e := item.(map[string]any)
		if e["type"] == "generation-create" {
			gen = e["body"].(map[string]any)
		}
	}
	if gen == nil || gen["usage"].(map[string]any)["output"] != float64(3) || gen["costDetails"].(map[string]any)["total"] != 0.01 {
		t.Fatalf("generation %+v batch %+v", gen, batch)
	}
}

func TestLifecycleIngestionIDsAreUnique(t *testing.T) {
	var payload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&payload)
	}))
	defer srv.Close()
	ex := langfuse.New(langfuse.Config{Endpoint: srv.URL})
	now := time.Now()
	events := []tracing.Event{
		{Type: tracing.EventStart, Kind: agent.KindTool, Name: "lookup", TraceID: "tr", SpanID: "sp", Start: now},
		{Type: tracing.EventEnd, Kind: agent.KindTool, Name: "lookup", TraceID: "tr", SpanID: "sp", Start: now, End: now},
	}
	if err := ex.Export(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, item := range payload["batch"].([]any) {
		e := item.(map[string]any)
		id := e["id"].(string)
		if ids[id] {
			t.Fatalf("duplicate ingestion id %q in %+v", id, payload["batch"])
		}
		ids[id] = true
	}
}
