// Package cozeloop exports callbacks through OTLP using cozeloop/Eino-aligned
// span metadata. It intentionally uses the OTLP transport rather than a
// vendor-specific SDK so exporters can run against cozeloop-compatible collectors.
package cozeloop

import (
	"encoding/json"
	"os"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/x/tracing"
	"github.com/threads3/threads3/x/tracing/otel"
)

type Config = otel.Config

// FromEnv uses the standard OTLP endpoint environment variables because this
// package is an OTLP semantic profile. It returns nil when OTLP is disabled.
func FromEnv(service string) *otel.Exporter {
	ep := os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
	tracesEndpoint := ep != ""
	if ep == "" {
		ep = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	}
	if ep == "" {
		return nil
	}
	if service == "" {
		service = os.Getenv("OTEL_SERVICE_NAME")
	}
	headers := map[string]string{}
	for _, kv := range strings.Split(os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"), ",") {
		if i := strings.IndexByte(kv, '='); i > 0 {
			headers[strings.TrimSpace(kv[:i])] = kv[i+1:]
		}
	}
	return New(otel.Config{Endpoint: ep, TracesEndpoint: tracesEndpoint, Headers: headers, Service: service})
}

func New(cfg Config) *otel.Exporter {
	base := cfg.MutateSpan
	cfg.MutateSpan = func(attrs map[string]any, ev tracing.Event) {
		if ev.Thread != "" {
			attrs["session.id"] = ev.Thread
		}
		switch ev.Kind {
		case agent.KindModel:
			attrs["cozeloop.span_type"] = "model"
		case agent.KindTool:
			attrs["cozeloop.span_type"] = "tool"
		case agent.KindRetriever:
			attrs["cozeloop.span_type"] = "retriever"
		}
		if ev.Input != nil {
			attrs["cozeloop.input"] = jsonString(ev.Input)
		}
		if ev.Output != nil {
			attrs["cozeloop.output"] = jsonString(ev.Output)
		}
		if base != nil {
			base(attrs, ev)
		}
	}
	return otel.New(cfg)
}

func jsonString(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(raw)
}

// NewHandler builds a unified callback handler exporting cozeloop OTLP spans.
func NewHandler(cfg Config, hcfg tracing.HandlerConfig) *tracing.Handler {
	hcfg.Exporter = New(cfg)
	return tracing.NewHandler(hcfg)
}
