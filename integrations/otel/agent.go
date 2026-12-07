package otel

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/schema"
)

// Middleware traces an agent (or deep) agent without the engine — the
// library mode — on the OpenTelemetry GenAI semantic conventions.
// Deprecated for new code: use x/tracing/otel.NewHandler with
// agent.WithCallbacks for the unified callback pipeline; this middleware is
// retained for compatibility. one
// trace per user input with an invoke_agent root span, a chat <model>
// span per model call and an execute_tool <name> span per tool call. A
// sub-agent called from a tool joins the trace under that tool's span.
// Attributes carry names, ids, settings and token counts — never prompts,
// replies, tool inputs or results.
//
//	exp, _ := otel.FromEnv("my-agent")
//	agent, _ := deep.New(m, deep.WithMiddleware(exp.Middleware()))
func (e *Exporter) Middleware() agent.Middleware { return &tracer{e: e, runs: map[string]*libRun{}} }

type tracer struct {
	e    *Exporter
	mu   sync.Mutex
	runs map[string]*libRun // trace key → open run
}

type libRun struct {
	key, trace, root, parent string
	agent, thread            string
	start                    time.Time
}

type spanCtxKey struct{}

type spanCtx struct{ trace, span string }

func (*tracer) Name() string { return "otel" }

func latestInput(msgs []schema.Message) string {
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == schema.RoleUser && !hasToolResult(msgs[i]) {
			return msgs[i].ID
		}
	}
	return ""
}

func hasToolResult(m schema.Message) bool {
	for _, b := range m.Content {
		if b.Type == schema.BlockToolResult {
			return true
		}
	}
	return false
}

func (t *tracer) run(ctx context.Context, rt *agent.Runtime, input string) *libRun {
	thread, agentName := "", ""
	if rt != nil {
		thread, agentName = rt.Thread, rt.Agent
	}
	key := thread + "\x00" + input
	trace, parent := traceID("agent:"+key), ""
	if sc, ok := ctx.Value(spanCtxKey{}).(spanCtx); ok {
		trace, parent = sc.trace, sc.span
	}
	mapKey := trace + "\x00" + key
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.runs[mapKey]
	if r == nil {
		r = &libRun{key: mapKey, trace: trace, root: spanID(trace, "agent:"+key), parent: parent,
			agent: agentName, thread: thread, start: time.Now()}
		t.runs[mapKey] = r
	}
	return r
}

func (t *tracer) closeRun(run *libRun) {
	t.mu.Lock()
	delete(t.runs, run.key)
	t.mu.Unlock()
	name := "invoke_agent"
	if run.agent != "" {
		name += " " + run.agent
	}
	t.emit(span{TraceID: run.trace, SpanID: run.root, ParentID: run.parent, Name: name, Kind: kindInternal,
		Start: run.start, End: time.Now(), Attrs: map[string]any{
			"gen_ai.operation.name": "invoke_agent", "gen_ai.agent.name": run.agent, "gen_ai.conversation.id": run.thread}})
}

func (t *tracer) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		rt := agent.RuntimeOf(ctx)
		run := t.run(ctx, rt, latestInput(req.Messages))
		start := time.Now()
		resp, err := next(ctx, req)
		info := schemaModelInfo(rt)
		name := "chat"
		if info.model != "" {
			name += " " + info.model
		}
		attrs := map[string]any{"gen_ai.operation.name": "chat", "gen_ai.provider.name": info.provider, "gen_ai.request.model": info.model,
			"gen_ai.agent.name": run.agent, "gen_ai.conversation.id": run.thread}
		if req.MaxOutputTokens > 0 {
			attrs["gen_ai.request.max_tokens"] = req.MaxOutputTokens
		}
		if req.Temperature != nil {
			attrs["gen_ai.request.temperature"] = *req.Temperature
		}
		if req.TopP != nil {
			attrs["gen_ai.request.top_p"] = *req.TopP
		}
		sp := span{TraceID: run.trace, SpanID: spanID(run.trace, "chat:"+id.New("span")), ParentID: run.root, Name: name, Kind: kindClient,
			Start: start, End: time.Now(), Attrs: attrs}
		switch {
		case err != nil:
			sp.Status, attrs["error.type"] = "error", errorType(err)
		case resp != nil:
			m := resp.Message
			attrs["gen_ai.response.id"] = m.ID
			if m.StopReason != "" {
				attrs["gen_ai.response.finish_reasons"] = []string{string(m.StopReason)}
			}
			if u := m.Usage; u != nil && u.Known {
				attrs["gen_ai.usage.input_tokens"] = u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
				attrs["gen_ai.usage.output_tokens"] = u.OutputTokens
				if u.CacheReadTokens > 0 {
					attrs["gen_ai.usage.cache_read.input_tokens"] = u.CacheReadTokens
				}
				if u.CacheWriteTokens > 0 {
					attrs["gen_ai.usage.cache_creation.input_tokens"] = u.CacheWriteTokens
				}
			}
		}
		t.emit(sp)
		if err != nil || resp != nil && resp.End {
			t.closeRun(run)
		}
		return resp, err
	}
}

func (t *tracer) WrapTool(next agent.ToolHandler) agent.ToolHandler {
	return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
		rt := agent.RuntimeOf(c)
		input := ""
		if rt != nil {
			input = latestInput(rt.View.Messages)
		}
		run := t.run(c, rt, input)
		sid := spanID(run.trace, "tool:"+call.ID+":"+id.New("span"))
		start := time.Now()
		out, err := next(c.WithValue(spanCtxKey{}, spanCtx{trace: run.trace, span: sid}), call)
		attrs := map[string]any{"gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": call.Name, "gen_ai.tool.call.id": call.ID,
			"gen_ai.tool.type": "function", "gen_ai.agent.name": run.agent, "gen_ai.conversation.id": run.thread}
		if call.Tool != nil {
			attrs["threads3.tool.effect"] = string(call.Tool.Spec().Effect)
		}
		sp := span{TraceID: run.trace, SpanID: sid, ParentID: run.root, Name: "execute_tool " + call.Name, Kind: kindInternal,
			Start: start, End: time.Now(), Attrs: attrs}
		switch {
		case durable.IsPause(err):
			attrs["threads3.tool.paused"] = true
		case err != nil:
			sp.Status, attrs["error.type"] = "error", errorType(err)
		case out.Result.IsError:
			sp.Status, attrs["error.type"] = "error", "tool_error"
		}
		t.emit(sp)
		return out, err
	}
}

type modelInfo struct{ provider, model string }

func schemaModelInfo(rt *agent.Runtime) modelInfo {
	if rt == nil || rt.Model == "" {
		return modelInfo{}
	}
	p, m, ok := strings.Cut(rt.Model, ":")
	if !ok {
		return modelInfo{model: rt.Model}
	}
	return modelInfo{provider: p, model: m}
}

func (t *tracer) emit(sp span) {
	t.e.mu.Lock()
	defer t.e.mu.Unlock()
	if t.e.closed {
		return
	}
	t.e.pending = append(t.e.pending, sp)
	if len(t.e.pending) >= 512 {
		t.e.sendLocked()
	}
}

// errorType is the error's schema code (internal for other errors).
func errorType(err error) string { return string(schema.CodeOf(err)) }
