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
