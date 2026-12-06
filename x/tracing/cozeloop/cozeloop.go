// Package cozeloop exports callbacks through OTLP using cozeloop/Eino-aligned
// span metadata. It intentionally uses the OTLP transport rather than a
// vendor-specific SDK so exporters can run against cozeloop-compatible collectors.
package cozeloop

import (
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
	return New(otel.Config{Endpoint: ep, Headers: headers, Service: service})
}

func New(cfg Config) *otel.Exporter {
	base := cfg.MutateSpan
	cfg.MutateSpan = func(attrs map[string]any, ev tracing.Event) {
		attrs["cozeloop.span.kind"] = strings.ToLower(string(ev.Kind))
		attrs["eino.operation.name"] = string(ev.Kind)
		if ev.Kind == agent.KindModel {
			_, modelName, _ := strings.Cut(ev.Name, ":")
			attrs["cozeloop.model"] = modelName
			attrs["eino.model.name"] = modelName
		}
		if ev.Usage != nil {
			attrs["cozeloop.usage.input_tokens"] = ev.Usage.InputTokens + ev.Usage.CacheReadTokens + ev.Usage.CacheWriteTokens
			attrs["cozeloop.usage.output_tokens"] = ev.Usage.OutputTokens
		}
		if base != nil {
			base(attrs, ev)
		}
	}
	return otel.New(cfg)
}

// NewHandler builds a unified callback handler exporting cozeloop OTLP spans.
func NewHandler(cfg Config, hcfg tracing.HandlerConfig) *tracing.Handler {
	hcfg.Exporter = New(cfg)
	return tracing.NewHandler(hcfg)
}
