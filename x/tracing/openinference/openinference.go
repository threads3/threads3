// Package openinference exports callbacks through OTLP using OpenInference
// semantic attributes (suitable for Phoenix and compatible collectors).
package openinference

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
		attrs["openinference.span.kind"] = kind(ev.Kind)
		if ev.Kind == agent.KindModel {
			provider, modelName, _ := strings.Cut(ev.Name, ":")
			if modelName == "" {
				modelName = provider
				provider = ""
			}
			attrs["llm.model_name"] = modelName
			attrs["llm.request.model_name"] = modelName
			if provider != "" {
				attrs["llm.system"] = provider
				attrs["llm.provider"] = provider
			}
		}
		if ev.Usage != nil {
			attrs["llm.token_count.prompt"] = ev.Usage.InputTokens + ev.Usage.CacheReadTokens + ev.Usage.CacheWriteTokens
			attrs["llm.token_count.completion"] = ev.Usage.OutputTokens
			attrs["llm.token_count.total"] = ev.Usage.InputTokens + ev.Usage.CacheReadTokens + ev.Usage.CacheWriteTokens + ev.Usage.OutputTokens
		}
		if ev.Input != nil {
			attrs["input.value"] = stringJSON(ev.Input)
			attrs["input.mime_type"] = "application/json"
		}
		if ev.Output != nil {
			attrs["output.value"] = stringJSON(ev.Output)
			attrs["output.mime_type"] = "application/json"
		}
		if base != nil {
			base(attrs, ev)
		}
	}
	return otel.New(cfg)
}
func kind(k agent.Kind) string {
	switch k {
	case agent.KindAgent:
		return "AGENT"
	case agent.KindModel:
		return "LLM"
	case agent.KindTool:
		return "TOOL"
	case agent.KindRetriever:
		return "RETRIEVER"
	default:
		return "CHAIN"
	}
}
func stringJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(raw)
}

// NewHandler builds a unified callback handler exporting OpenInference OTLP spans.
func NewHandler(cfg Config, hcfg tracing.HandlerConfig) *tracing.Handler {
	hcfg.Exporter = New(cfg)
	return tracing.NewHandler(hcfg)
}
