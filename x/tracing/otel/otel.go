// Package otel exports unified execution callbacks as OTLP/HTTP JSON spans
// using OpenTelemetry GenAI semantic attributes. It is stdlib-only.
package otel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/x/tracing"
)

// SpanMutator can add vendor/profile attributes before a span is encoded.
type SpanMutator func(attrs map[string]any, ev tracing.Event)

// Config configures an Exporter.
type Config struct {
	// Endpoint is the OTLP collector base URL unless TracesEndpoint is true.
	Endpoint string
	// TracesEndpoint marks Endpoint as the complete traces URL. It is used for
	// OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, which the OTLP specification defines
	// as a full signal-specific URL.
	TracesEndpoint bool
	Headers        map[string]string
	Service        string
	Client         *http.Client
	MutateSpan     SpanMutator
}

// Exporter converts batches of tracing events into OTLP spans.
type Exporter struct{ cfg Config }

func New(cfg Config) *Exporter {
	if cfg.Service == "" {
		cfg.Service = "threads3"
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 10 * time.Second}
	}
	if !cfg.TracesEndpoint {
		cfg.Endpoint = strings.TrimSuffix(cfg.Endpoint, "/")
	}
	if cfg.Headers != nil {
		headers := make(map[string]string, len(cfg.Headers))
		for k, v := range cfg.Headers {
			headers[k] = v
		}
		cfg.Headers = headers
	}
	return &Exporter{cfg: cfg}
}

// FromEnv reads OTEL_EXPORTER_OTLP_TRACES_ENDPOINT or
// OTEL_EXPORTER_OTLP_ENDPOINT and returns nil when tracing is disabled.
func FromEnv(service string) *Exporter { return FromEnvFunc(os.Getenv, service) }

func FromEnvFunc(getenv func(string) string, service string) *Exporter {
	ep := getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
	tracesEndpoint := ep != ""
	if ep == "" {
		ep = getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	}
	if ep == "" {
		return nil
	}
	if service == "" {
		service = getenv("OTEL_SERVICE_NAME")
	}
	headers := map[string]string{}
	for _, kv := range strings.Split(getenv("OTEL_EXPORTER_OTLP_HEADERS"), ",") {
		if i := strings.IndexByte(kv, '='); i > 0 {
			headers[strings.TrimSpace(kv[:i])] = kv[i+1:]
		}
	}
	return New(Config{Endpoint: ep, TracesEndpoint: tracesEndpoint, Headers: headers, Service: service})
}

// Export implements tracing.Exporter. Stream chunks are represented by the
// enclosing model span rather than individual OTLP spans.
func (e *Exporter) Export(ctx context.Context, events []tracing.Event) error {
	if e == nil || e.cfg.Endpoint == "" {
		return nil
	}
	spans := make([]span, 0, len(events))
	for _, ev := range events {
		switch ev.Type {
		case tracing.EventEnd, tracing.EventError:
			start := ev.Start
			if start.IsZero() {
				start = ev.End
			}
			spans = append(spans, makeSpan(ev, start, e.cfg.MutateSpan))
		}
	}
	if len(spans) == 0 {
		return nil
	}
	return e.post(ctx, spans)
}

func makeSpan(ev tracing.Event, start time.Time, mutate SpanMutator) span {
	attrs := map[string]any{}
	for k, v := range ev.Attrs {
		attrs[k] = v
	}
	if ev.Thread != "" {
		attrs["gen_ai.conversation.id"] = ev.Thread
	}
	if len(ev.Path) != 0 {
		attrs["gen_ai.agent.name"] = ev.Path[len(ev.Path)-1]
	}
	copyAttr(attrs, "threads3.model.max_output_tokens", "gen_ai.request.max_tokens")
	copyAttr(attrs, "threads3.model.temperature", "gen_ai.request.temperature")
	copyAttr(attrs, "threads3.model.top_p", "gen_ai.request.top_p")
	copyAttr(attrs, "threads3.model.stop_sequences", "gen_ai.request.stop_sequences")
	copyAttr(attrs, "threads3.model.tool_choice", "gen_ai.request.tool_choice")
	copyAttr(attrs, "threads3.model.response_id", "gen_ai.response.id")
	copyAttr(attrs, "threads3.model.response_model", "gen_ai.response.model")
	copyAttr(attrs, "threads3.model.finish_reasons", "gen_ai.response.finish_reasons")
	copyAttr(attrs, "threads3.tool.call_id", "gen_ai.tool.call.id")
	name := string(ev.Kind) + " " + ev.Name
	kind := 1
	switch ev.Kind {
	case agent.KindAgent:
		name = "invoke_agent " + ev.Name
		attrs["gen_ai.operation.name"] = "invoke_agent"
	case agent.KindModel:
		provider, modelName, _ := strings.Cut(ev.Name, ":")
		if modelName == "" {
			modelName = provider
			provider = ""
		}
		name = "chat " + modelName
		kind = 3
		attrs["gen_ai.operation.name"] = "chat"
		attrs["gen_ai.request.model"] = modelName
		if provider != "" {
			attrs["gen_ai.provider.name"] = provider
		}
	case agent.KindTool:
		name = "execute_tool " + ev.Name
		attrs["gen_ai.operation.name"] = "execute_tool"
		attrs["gen_ai.tool.name"] = ev.Name
		attrs["gen_ai.tool.type"] = "function"
	default:
		attrs["gen_ai.operation.name"] = string(ev.Kind)
	}
	if ev.Usage != nil {
		attrs["gen_ai.usage.input_tokens"] = ev.Usage.InputTokens + ev.Usage.CacheReadTokens + ev.Usage.CacheWriteTokens
		attrs["gen_ai.usage.output_tokens"] = ev.Usage.OutputTokens
		if ev.Usage.CacheReadTokens != 0 {
			attrs["gen_ai.usage.cache_read.input_tokens"] = ev.Usage.CacheReadTokens
		}
		if ev.Usage.CacheWriteTokens != 0 {
			attrs["gen_ai.usage.cache_creation.input_tokens"] = ev.Usage.CacheWriteTokens
		}
	}
	if ev.Input != nil {
		attrs["gen_ai.input.messages"] = jsonString(ev.Input)
	}
	if ev.Output != nil {
		attrs["gen_ai.output.messages"] = jsonString(ev.Output)
	}
	status := "ok"
	if ev.Error != "" {
		status = "error"
		attrs["error.type"] = ev.ErrorType
	}
	if mutate != nil {
		mutate(attrs, ev)
	}
	return span{TraceID: ev.TraceID, SpanID: ev.SpanID, ParentID: ev.ParentID, Name: name, Start: start, End: ev.End, Status: status, Attrs: attrs, Kind: kind}
}

func copyAttr(attrs map[string]any, from, to string) {
	if v, ok := attrs[from]; ok {
		attrs[to] = v
	}
}

func jsonString(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(raw)
}

type span struct {
	TraceID, SpanID, ParentID, Name string
	Start, End                      time.Time
	Status                          string
	Attrs                           map[string]any
	Kind                            int
}

func (e *Exporter) tracesURL() string {
	if e.cfg.TracesEndpoint {
		return e.cfg.Endpoint
	}
	return e.cfg.Endpoint + "/v1/traces"
}

func (e *Exporter) post(ctx context.Context, spans []span) error {
	body, _ := json.Marshal(map[string]any{"resourceSpans": []any{map[string]any{
		"resource":   map[string]any{"attributes": []any{map[string]any{"key": "service.name", "value": map[string]any{"stringValue": e.cfg.Service}}}},
		"scopeSpans": []any{map[string]any{"scope": map[string]any{"name": "threads3"}, "spans": spansToOTLP(spans)}},
	}}})
	var last error
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, "POST", e.tracesURL(), bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range e.cfg.Headers {
			req.Header.Set(k, v)
		}
		resp, err := e.cfg.Client.Do(req)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode < 400 {
				return nil
			}
			last = fmt.Errorf("otel export status %s", resp.Status)
			if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
				return last
			}
		} else {
			last = err
		}
		select {
		case <-time.After(time.Duration(100*(1<<attempt)) * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return last
}

func spansToOTLP(in []span) []any {
	out := make([]any, 0, len(in))
	for _, s := range in {
		attrs := make([]any, 0, len(s.Attrs))
		for k, v := range s.Attrs {
			attrs = append(attrs, map[string]any{"key": k, "value": attrValue(v)})
		}
		out = append(out, map[string]any{"traceId": s.TraceID, "spanId": s.SpanID, "parentSpanId": s.ParentID, "name": s.Name, "kind": s.Kind, "startTimeUnixNano": fmt.Sprint(s.Start.UnixNano()), "endTimeUnixNano": fmt.Sprint(s.End.UnixNano()), "attributes": attrs, "status": map[string]any{"code": map[bool]int{true: 2, false: 1}[s.Status == "error"]}})
	}
	return out
}
func attrValue(v any) map[string]any {
	switch x := v.(type) {
	case string:
		return map[string]any{"stringValue": x}
	case int:
		return map[string]any{"intValue": fmt.Sprint(x)}
	case int64:
		return map[string]any{"intValue": fmt.Sprint(x)}
	case float64:
		return map[string]any{"doubleValue": x}
	case bool:
		return map[string]any{"boolValue": x}
	case []string:
		vals := make([]any, 0, len(x))
		for _, v := range x {
			vals = append(vals, map[string]any{"stringValue": v})
		}
		return map[string]any{"arrayValue": map[string]any{"values": vals}}
	default:
		return map[string]any{"stringValue": fmt.Sprint(x)}
	}
}

// NewHandler builds a unified callback handler exporting to this OTLP exporter.
func NewHandler(cfg Config, hcfg tracing.HandlerConfig) *tracing.Handler {
	hcfg.Exporter = New(cfg)
	return tracing.NewHandler(hcfg)
}
