package otel

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Middleware traces an agentkit (or deep) agent without the engine — the
// library mode — on the OpenTelemetry GenAI semantic conventions: one
// trace per run (a user input and the model/tool turns that answer it)
// with an `invoke_agent` root span, a `chat <model>` span per model call
// and an `execute_tool <name>` span per tool call. A sub-agent with the
// same middleware called from a tool (deep's task) joins the trace under
// that tool's span. Attributes carry names, ids, settings and token
// counts — never prompts, replies, tool inputs or results.
//
//	exp, _ := otel.FromEnv("my-agent")
//	agent, _ := deep.New(m, deep.WithMiddleware(exp.Middleware()))
func (e *Exporter) Middleware() agentkit.Middleware { return &tracer{e: e, runs: map[string]*libRun{}} }

type tracer struct {
	e    *Exporter
	mu   sync.Mutex
	runs map[string]*libRun // trace id → open run
}

type libRun struct {
	trace, root, parent string
	agent, thread       string
	start               time.Time
}

type spanCtxKey struct{}

// spanCtx is the trace and span a nested agent's spans hang under.
type spanCtx struct{ trace, span string }

func (*tracer) Name() string    { return "otel" }
func (*tracer) Hooks() []string { return []string{"wrap_model_call", "wrap_tool_call", "after_agent"} }

// run is the open run of the current request: keyed by the thread and the
// user input that started it, under the caller's span when nested.
func (t *tracer) run(ctx context.Context, s kernel.State, rt *agentkit.Runtime) *libRun {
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
	key := thread + "\x00" + input
	tid, parent := traceID("agentkit:"+key), ""
	if sc, ok := ctx.Value(spanCtxKey{}).(spanCtx); ok {
		tid, parent = sc.trace, sc.span
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.runs[tid+"\x00"+key]
	if r == nil {
		r = &libRun{trace: tid, root: spanID(tid, "agent:"+key), parent: parent, agent: agent, thread: thread, start: time.Now()}
		t.runs[tid+"\x00"+key] = r
	}
	return r
}

func (t *tracer) WrapModelCall(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	run := t.run(ctx, r.State, r.Runtime)
	start := time.Now()
	resp, err := next(ctx, r)
	info := r.Model.Info()
	name := "chat"
	if info.Model != "" {
		name += " " + info.Model
	}
	attrs := map[string]any{"gen_ai.operation.name": "chat", "gen_ai.provider.name": info.Provider, "gen_ai.request.model": info.Model,
		"gen_ai.agent.name": run.agent, "gen_ai.conversation.id": run.thread}
	st := r.Settings
	if st.MaxOutputTokens > 0 {
		attrs["gen_ai.request.max_tokens"] = st.MaxOutputTokens
	}
	if st.Temperature != nil {
		attrs["gen_ai.request.temperature"] = *st.Temperature
	}
	if st.TopP != nil {
		attrs["gen_ai.request.top_p"] = *st.TopP
	}
	sp := span{TraceID: run.trace, SpanID: spanID(run.trace, "chat:"+id.New("span")), ParentID: run.root, Name: name, Kind: kindClient,
		Start: start, End: time.Now(), Attrs: attrs}
	switch {
	case err != nil:
		sp.Status, attrs["error.type"] = "error", errorType(err)
	case resp != nil && resp.Message != nil:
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
	return resp, err
}

func (t *tracer) WrapToolCall(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	run := t.run(ctx, c.State, c.Runtime)
	sid := spanID(run.trace, "tool:"+c.ID+":"+id.New("span"))
	start := time.Now()
	res, err := next(context.WithValue(ctx, spanCtxKey{}, spanCtx{trace: run.trace, span: sid}), c)
	attrs := map[string]any{"gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": c.Name, "gen_ai.tool.call.id": c.ID,
		"gen_ai.tool.type": "function", "gen_ai.agent.name": run.agent, "gen_ai.conversation.id": run.thread}
	if c.Tool != nil {
		attrs["threads3.tool.effect"] = string(c.Tool.Spec().Effect)
	}
	sp := span{TraceID: run.trace, SpanID: sid, ParentID: run.root, Name: "execute_tool " + c.Name, Kind: kindInternal,
		Start: start, End: time.Now(), Attrs: attrs}
	switch {
	case kernel.IsInterrupt(err):
		attrs["threads3.tool.paused"] = true
	case err != nil:
		sp.Status, attrs["error.type"] = "error", errorType(err)
	case res.IsError:
		sp.Status, attrs["error.type"] = "error", "tool_error"
	}
	t.emit(sp)
	return res, err
}

// AfterAgent closes the run's root span.
func (t *tracer) AfterAgent(ctx context.Context, c *agentkit.Context) error {
	run := t.run(ctx, c.State, c.Runtime)
	t.mu.Lock()
	for k, r := range t.runs {
		if r == run {
			delete(t.runs, k)
		}
	}
	t.mu.Unlock()
	name := "invoke_agent"
	if run.agent != "" {
		name += " " + run.agent
	}
	t.emit(span{TraceID: run.trace, SpanID: run.root, ParentID: run.parent, Name: name, Kind: kindInternal, Start: run.start, End: time.Now(),
		Attrs: map[string]any{"gen_ai.operation.name": "invoke_agent", "gen_ai.agent.name": run.agent, "gen_ai.conversation.id": run.thread}})
	return nil
}

// The tracer takes part in these hooks only (HookLister).
var (
	_ agentkit.WrapModelCallHook = (*tracer)(nil)
	_ agentkit.WrapToolCallHook  = (*tracer)(nil)
	_ agentkit.AfterAgentHook    = (*tracer)(nil)
	_ agentkit.HookLister        = (*tracer)(nil)
)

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
