package openinference

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/x/tracing"
)

func TestKindMapping(t *testing.T) {
	if kind(agent.KindAgent) != "AGENT" || kind(agent.KindModel) != "LLM" || kind(agent.KindTool) != "TOOL" {
		t.Fatal("kind mapping")
	}
}

func TestFromEnvPreservesTraceEndpoint(t *testing.T) {
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { path = r.URL.Path }))
	defer srv.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", srv.URL+"/v1/traces")
	ex := FromEnv("svc")
	if ex == nil {
		t.Fatal("nil exporter")
	}
	now := time.Now()
	err := ex.Export(context.Background(), []tracing.Event{{Type: tracing.EventEnd, Kind: agent.KindTool, Name: "lookup", TraceID: "11111111111111111111111111111111", SpanID: "2222222222222222", Start: now, End: now}})
	if err != nil {
		t.Fatal(err)
	}
	if path != "/v1/traces" {
		t.Fatalf("path %q", path)
	}
}
