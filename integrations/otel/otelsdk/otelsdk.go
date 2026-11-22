// Package otelsdk traces and measures agentkit and deep agents with the
// OpenTelemetry API — your own TracerProvider and MeterProvider, so agent
// spans share the application's exporters, sampling and propagation and
// nest under the span of the request that invoked the agent:
//
//	agent, err := deep.New(m, deep.WithMiddleware(otelsdk.Middleware(otelsdk.Config{})))
//
// It follows the OpenTelemetry GenAI semantic conventions: one
// `invoke_agent <agent>` span per run (a user input and the model and tool
// turns answering it), a `chat <model>` CLIENT span per model call and an
// `execute_tool <name>` span per tool call; a sub-agent with the same
// middleware, called from a tool (deep's task), nests under that tool's
// span. Metrics: gen_ai.client.token.usage and
// gen_ai.client.operation.duration. Attributes carry names, ids, settings
// and token counts — never prompts, replies, tool inputs or results.
//
// It is a module of its own so the framework stays free of the
// OpenTelemetry dependencies; package integrations/otel exports without
// the SDK.
package otelsdk

import (
	"context"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// ScopeName is the instrumentation scope of the tracer and meter.
const ScopeName = "github.com/threads3/threads3/integrations/otel/otelsdk"

// Config chooses the providers (nil = the global ones, otel.SetTracerProvider
// / otel.SetMeterProvider).
type Config struct {
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	// MaxOpenRuns bounds the runs kept open between their first call and
	// after_agent (a run paused for approval may never finish in this
	// process); the oldest is ended when full. Default 4096.
	MaxOpenRuns int
}

// Middleware returns the tracing middleware. One middleware can serve
// many agents.
func Middleware(cfg Config) agentkit.Middleware {
	tp, mp := cfg.TracerProvider, cfg.MeterProvider
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	if cfg.MaxOpenRuns <= 0 {
		cfg.MaxOpenRuns = 4096
	}
	meter := mp.Meter(ScopeName)
	// errors creating instruments leave no-op instruments behind (OTel API)
	tokens, _ := meter.Int64Histogram("gen_ai.client.token.usage", metric.WithUnit("{token}"),
		metric.WithDescription("Number of input and output tokens used"),
		metric.WithExplicitBucketBoundaries(1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864))
	duration, _ := meter.Float64Histogram("gen_ai.client.operation.duration", metric.WithUnit("s"),
		metric.WithDescription("GenAI operation duration"),
		metric.WithExplicitBucketBoundaries(0.01, 0.02, 0.04, 0.08, 0.16, 0.32, 0.64, 1.28, 2.56, 5.12, 10.24, 20.48, 40.96, 81.92))
	return &tracer{tr: tp.Tracer(ScopeName), tokens: tokens, duration: duration, max: cfg.MaxOpenRuns, runs: map[string]*run{}}
}

type tracer struct {
	tr       trace.Tracer
	tokens   metric.Int64Histogram
	duration metric.Float64Histogram
	max      int

	mu    sync.Mutex
	runs  map[string]*run // run key → open run
	order []string        // keys oldest first (MaxOpenRuns)
}

type run struct {
	key           string
	span          trace.Span
	ctx           context.Context // carries span: parent of the run's calls
	agent, thread string
}

func (*tracer) Name() string    { return "otel" }
func (*tracer) Hooks() []string { return []string{"wrap_model_call", "wrap_tool_call", "after_agent"} }

// The tracer takes part in these hooks only (HookLister).
var (
	_ agentkit.WrapModelCallHook = (*tracer)(nil)
	_ agentkit.WrapToolCallHook  = (*tracer)(nil)
	_ agentkit.AfterAgentHook    = (*tracer)(nil)
	_ agentkit.HookLister        = (*tracer)(nil)
)

// runFor is the open run answering the current user input, started under
// the caller's span (ctx) the first time it is seen.
func (t *tracer) runFor(ctx context.Context, s kernel.State, rt *agentkit.Runtime) *run {
	thread, agent := "", ""
	if rt != nil {
		thread, agent = rt.Thread, rt.Agent
	}
	input := ""
	msgs := agentkit.Messages.Shared(s)
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == schema.RoleUser && !slices.ContainsFunc(msgs[i].Content, func(b schema.Block) bool { return b.Type == schema.BlockToolResult }) {
			input = msgs[i].ID
			break
		}
	}
	parent := trace.SpanContextFromContext(ctx)
	key := parent.TraceID().String() + "/" + parent.SpanID().String() + "\x00" + agent + "\x00" + thread + "\x00" + input
	t.mu.Lock()
	defer t.mu.Unlock()
	if r := t.runs[key]; r != nil {
		return r
	}
	name := "invoke_agent"
	if agent != "" {
		name += " " + agent
	}
	rctx, span := t.tr.Start(ctx, name, trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(
		attribute.String("gen_ai.operation.name", "invoke_agent"), attribute.String("gen_ai.agent.name", agent),
		attribute.String("gen_ai.conversation.id", thread)))
	r := &run{key: key, span: span, ctx: rctx, agent: agent, thread: thread}
	t.runs[key] = r
	t.order = append(t.order, key)
	for len(t.order) > t.max { // a paused run that never finished here
		old := t.order[0]
		t.order = t.order[1:]
		if o := t.runs[old]; o != nil {
			delete(t.runs, old)
			o.span.SetAttributes(attribute.Bool("threads3.run.open", true))
			o.span.End()
		}
	}
	return r
}

// spanCtx is ctx with the run's span as the current one, keeping ctx's
// cancellation and values.
func spanCtx(ctx context.Context, r *run) context.Context {
	return trace.ContextWithSpan(ctx, trace.SpanFromContext(r.ctx))
}

func (t *tracer) WrapModelCall(ctx context.Context, req *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	r := t.runFor(ctx, req.State, req.Runtime)
	info := req.Model.Info()
	name := "chat"
	if info.Model != "" {
		name += " " + info.Model
	}
	attrs := []attribute.KeyValue{attribute.String("gen_ai.operation.name", "chat"), attribute.String("gen_ai.provider.name", info.Provider),
		attribute.String("gen_ai.request.model", info.Model), attribute.String("gen_ai.agent.name", r.agent),
		attribute.String("gen_ai.conversation.id", r.thread)}
	st := req.Settings
	if st.MaxOutputTokens > 0 {
		attrs = append(attrs, attribute.Int("gen_ai.request.max_tokens", st.MaxOutputTokens))
	}
	if st.Temperature != nil {
		attrs = append(attrs, attribute.Float64("gen_ai.request.temperature", *st.Temperature))
	}
	if st.TopP != nil {
		attrs = append(attrs, attribute.Float64("gen_ai.request.top_p", *st.TopP))
	}
	start := time.Now()
	cctx, span := t.tr.Start(spanCtx(ctx, r), name, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	resp, err := next(cctx, req)
	metricAttrs := []attribute.KeyValue{attribute.String("gen_ai.operation.name", "chat"), attribute.String("gen_ai.provider.name", info.Provider),
		attribute.String("gen_ai.request.model", info.Model)}
	switch {
	case err != nil:
		et := string(schema.CodeOf(err))
		span.SetAttributes(attribute.String("error.type", et))
		span.SetStatus(codes.Error, et)
		metricAttrs = append(metricAttrs, attribute.String("error.type", et))
	case resp != nil && resp.Message != nil:
		m := resp.Message
		if m.ID != "" {
			span.SetAttributes(attribute.String("gen_ai.response.id", m.ID))
		}
		if m.Model != "" {
			span.SetAttributes(attribute.String("gen_ai.response.model", m.Model))
		}
		if m.StopReason != "" {
			span.SetAttributes(attribute.StringSlice("gen_ai.response.finish_reasons", []string{m.StopReason}))
		}
		if u := m.Usage; u != nil && u.Known {
			in := u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
			span.SetAttributes(attribute.Int64("gen_ai.usage.input_tokens", in), attribute.Int64("gen_ai.usage.output_tokens", u.OutputTokens))
			if u.CacheReadTokens > 0 {
				span.SetAttributes(attribute.Int64("gen_ai.usage.cache_read.input_tokens", u.CacheReadTokens))
			}
			if u.CacheWriteTokens > 0 {
				span.SetAttributes(attribute.Int64("gen_ai.usage.cache_creation.input_tokens", u.CacheWriteTokens))
			}
			t.tokens.Record(ctx, in, metric.WithAttributes(append(slices.Clone(metricAttrs), attribute.String("gen_ai.token.type", "input"))...))
			t.tokens.Record(ctx, u.OutputTokens, metric.WithAttributes(append(slices.Clone(metricAttrs), attribute.String("gen_ai.token.type", "output"))...))
		}
	}
	span.End()
	t.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(metricAttrs...))
	return resp, err
}

func (t *tracer) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	r := t.runFor(ctx, c.State, c.Runtime)
	attrs := []attribute.KeyValue{attribute.String("gen_ai.operation.name", "execute_tool"), attribute.String("gen_ai.tool.name", c.Name),
		attribute.String("gen_ai.tool.call.id", c.ID), attribute.String("gen_ai.tool.type", "function"),
		attribute.String("gen_ai.agent.name", r.agent), attribute.String("gen_ai.conversation.id", r.thread)}
	if c.Tool != nil {
		attrs = append(attrs, attribute.String("threads3.tool.effect", string(c.Tool.Spec().Effect)))
	}
	start := time.Now()
	tctx, span := t.tr.Start(spanCtx(ctx, r), "execute_tool "+c.Name, trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(attrs...))
	res, err := next(tctx, c) // a sub-agent invoked by the tool nests under its span
	metricAttrs := []attribute.KeyValue{attribute.String("gen_ai.operation.name", "execute_tool"), attribute.String("gen_ai.tool.name", c.Name)}
	switch {
	case kernel.IsInterrupt(err):
		span.SetAttributes(attribute.Bool("threads3.tool.paused", true))
	case err != nil:
		et := string(schema.CodeOf(err))
		span.SetAttributes(attribute.String("error.type", et))
		span.SetStatus(codes.Error, et)
		metricAttrs = append(metricAttrs, attribute.String("error.type", et))
	case res.IsError:
		span.SetAttributes(attribute.String("error.type", "tool_error"))
		span.SetStatus(codes.Error, "tool_error")
		metricAttrs = append(metricAttrs, attribute.String("error.type", "tool_error"))
	}
	span.End()
	t.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(metricAttrs...))
	return res, err
}

// AfterAgent ends the run's span.
func (t *tracer) AfterAgent(ctx context.Context, c *agentkit.Context) error {
	r := t.runFor(ctx, c.State, c.Runtime)
	t.mu.Lock()
	delete(t.runs, r.key)
	if i := slices.Index(t.order, r.key); i >= 0 {
		t.order = slices.Delete(t.order, i, i+1)
	}
	t.mu.Unlock()
	r.span.End()
	return nil
}
