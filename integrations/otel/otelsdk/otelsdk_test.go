package otelsdk_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/otel/otelsdk"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func reply(content ...schema.Block) fake.Step {
	stop := schema.StopEndTurn
	for _, b := range content {
		if b.Type == schema.BlockToolUse {
			stop = schema.StopToolUse
		}
	}
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: stop, Content: content,
		Usage: &schema.Usage{InputTokens: 10, OutputTokens: 5, Known: true}}}
}

// Agent runs become spans of the caller's trace through the application's
// providers; a sub-agent nests under the calling tool's span; token usage
// and durations are recorded as GenAI metrics; content never leaks.
func TestMiddlewareUsesTheApplicationsProviders(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	mw := otelsdk.Middleware(otelsdk.Config{TracerProvider: tp, MeterProvider: mp})

	child, err := agent.New(agent.Config{Name: "child", Model: fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "small"},
		Steps: []fake.Step{reply(schema.Block{Type: schema.BlockText, Text: "child answer"})}}), Middleware: []agent.Middleware{mw}})
	if err != nil {
		t.Fatal(err)
	}
	ask := tool.Func(tool.Spec{Name: "ask_child", Version: "1", Effect: tool.EffectReadOnly, Description: "ask"},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			out, err := child.Run(ctx, "sub question")
			if err != nil {
				return tool.Result{}, err
			}
			return tool.TextResult(out.Text(), false), nil
		})
	a, err := agent.New(agent.Config{Name: "main", Model: fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "big"}, Steps: []fake.Step{
		reply(schema.Block{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "ask_child", Input: json.RawMessage(`{}`)}),
		reply(schema.Block{Type: schema.BlockText, Text: "done"}),
	}}), Tools: []tool.Tool{ask}, Middleware: []agent.Middleware{mw}})
	if err != nil {
		t.Fatal(err)
	}

	// the request span of the application calling the agent
	ctx, request := tp.Tracer("app").Start(context.Background(), "POST /chat")
	if _, err := a.Invoke(ctx, "t1", agent.Prompt("a secret question")); err != nil {
		t.Fatal(err)
	}
	request.End()

	byName := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range spans.Ended() {
		byName[s.Name()] = s
		if s.SpanContext().TraceID() != request.SpanContext().TraceID() {
			t.Fatalf("%s is in another trace", s.Name())
		}
		for _, kv := range s.Attributes() {
			if v := kv.Value.String(); strings.Contains(v, "secret") || strings.Contains(v, "answer") {
				t.Fatalf("content leaked in %s %s=%s", s.Name(), kv.Key, v)
			}
		}
	}
	parent := func(name string) trace.SpanID { return byName[name].Parent().SpanID() }
	id := func(name string) trace.SpanID { return byName[name].SpanContext().SpanID() }
	for _, n := range []string{"invoke_agent main", "chat big", "execute_tool ask_child", "invoke_agent child", "chat small"} {
		if byName[n] == nil {
			t.Fatalf("no %q span; got %v", n, names(spans.Ended()))
		}
	}
	if parent("invoke_agent main") != request.SpanContext().SpanID() || parent("chat big") != id("invoke_agent main") ||
		parent("execute_tool ask_child") != id("invoke_agent main") || parent("invoke_agent child") != id("execute_tool ask_child") ||
		parent("chat small") != id("invoke_agent child") {
		t.Fatal("span tree: the run under the request, calls under the run, the sub-agent under the tool")
	}
	if byName["chat big"].SpanKind() != trace.SpanKindClient {
		t.Fatal("chat spans are CLIENT spans")
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			got[m.Name] = true
			if m.Name == "gen_ai.client.token.usage" {
				h := m.Data.(metricdata.Histogram[int64])
				var sum int64
				for _, dp := range h.DataPoints {
					sum += dp.Sum
				}
				if sum != 45 { // 3 model calls × (10 in + 5 out)
					t.Fatalf("token usage sum %d, want 45", sum)
				}
			}
		}
	}
	if !got["gen_ai.client.token.usage"] || !got["gen_ai.client.operation.duration"] {
		t.Fatalf("metrics %v", got)
	}
}

// A run paused for approval keeps its span open; the bound ends it.
func TestOpenRunsAreBounded(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	mw := otelsdk.Middleware(otelsdk.Config{TracerProvider: tp, MaxOpenRuns: 1})
	send := tool.Func(tool.Spec{Name: "send", Version: "1", Effect: tool.EffectExternalWrite, Description: "send"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("sent", false), nil })
	for _, thread := range []string{"a", "b"} {
		a, err := agent.New(agent.Config{Model: fake.Script(fake.Call("send", map[string]any{})), Tools: []tool.Tool{send},
			Middleware: []agent.Middleware{agent.RequireApproval("send"), mw}})
		if err != nil {
			t.Fatal(err)
		}
		if res, err := a.Invoke(context.Background(), thread, agent.Prompt("go")); err != nil || !res.Interrupted() {
			t.Fatalf("%v %+v", err, res)
		}
	}
	ended := 0
	for _, s := range spans.Ended() {
		if strings.HasPrefix(s.Name(), "invoke_agent") {
			ended++
		}
	}
	if ended != 1 {
		t.Fatalf("%d run spans ended, want the oldest of two (MaxOpenRuns 1)", ended)
	}
}

func names(ss []sdktrace.ReadOnlySpan) []string {
	var out []string
	for _, s := range ss {
		out = append(out, s.Name())
	}
	return out
}
