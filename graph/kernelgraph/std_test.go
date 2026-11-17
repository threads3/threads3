package kernelgraph_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/graph/kernelgraph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func say(text string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}
}

func TestStdModelAndToolNodes(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{say(`{"city": 7}`), say(`{"city":"Oslo"}`)}})
	var got atomic.Value
	lookup := tool.Typed(tool.Spec{Name: "weather", Version: "1", Effect: tool.EffectReadOnly},
		func(_ context.Context, c tool.Call, in struct {
			City string `json:"city"`
		}) (tool.Result, error) {
			got.Store(c.IdempotencyKey)
			return tool.TextResult(`{"temp":4,"city":"`+in.City+`"}`, false), nil
		})
	g := graph.New("wx", "1").State("input", "").State("place", "").State("wx", "").
		Model("extract", "Where does {{input}} happen?", "place", json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`),
			graph.Edge{To: "fetch"}).
		Tool("fetch", "weather", json.RawMessage(`{"city":"{{place.city}}"}`), "wx").
		StartFrom("extract").OutputKey("wx").Build()
	wf := compile(t, g, kernelgraph.Options{Exec: kernelgraph.Std{Model: m, Tools: []tool.Tool{lookup}}})
	res, err := wf.Run(ctx, "t", "the conference")
	if err != nil {
		t.Fatal(err)
	}
	if string(res.State["place"]) != `{"city":"Oslo"}` || string(res.Output) != `{"city":"Oslo","temp":4}` {
		t.Fatalf("place=%s wx=%s", res.State["place"], res.Output)
	}
	reqs := m.Requests()
	if len(reqs) != 2 || !strings.Contains(agentkit.TextOf(reqs[1].Messages[0]), "failed schema validation") {
		t.Fatalf("schema retry missing: %d requests", len(reqs))
	}
	if k, _ := got.Load().(string); !strings.HasPrefix(k, "t/") {
		t.Fatalf("idempotency key = %q", k)
	}

	// a tool error result fails the node; OnError routes it
	bad := tool.Func(tool.Spec{Name: "weather", Version: "1", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			return tool.TextResult("upstream down", true), nil
		})
	g2 := graph.New("wx2", "1").State("input", "").State("wx", "").State("err", "").
		Tool("fetch", "weather", json.RawMessage(`{}`), "wx").StartFrom("fetch").OutputKey("err").Build()
	f := g2.Nodes["fetch"]
	f.OnError = &graph.ErrorRoute{To: graph.END, Key: "err"}
	g2.Nodes["fetch"] = f
	res, err = compile(t, g2, kernelgraph.Options{Exec: kernelgraph.Std{Tools: []tool.Tool{bad}}}).Run(ctx, "u", "")
	if err != nil || !strings.Contains(string(res.Output), "upstream down") {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestStdAgentNodePausesTheWorkflow(t *testing.T) {
	var sent atomic.Int32
	send := tool.Func(tool.Spec{Name: "send", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			sent.Add(1)
			return tool.TextResult("sent", false), nil
		})
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
			{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "send", Input: json.RawMessage(`{"to":"ops"}`)}}}},
		say("notified ops"),
	}})
	notifier, err := agentkit.New(m, agentkit.WithTools(send),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send": {}})))
	if err != nil {
		t.Fatal(err)
	}
	g := graph.New("ops", "1").State("input", "").State("report", "").
		Agent("notify", "notifier", "Tell ops: {{input}}", "report").
		StartFrom("notify").OutputKey("report").Build()
	wf := compile(t, g, kernelgraph.Options{Exec: kernelgraph.Std{Agents: map[string]*agentkit.Agent{"notifier": notifier}}})
	res, err := wf.Run(ctx, "t", "disk full")
	if err != nil || !res.Interrupted() || sent.Load() != 0 {
		t.Fatalf("%+v %v sent=%d", res, err, sent.Load())
	}
	res, err = wf.Resume(ctx, "t", kernelgraph.Answer(res, json.RawMessage(`{"type":"approve"}`)))
	if err != nil || res.Interrupted() || res.Text != "notified ops" || sent.Load() != 1 {
		t.Fatalf("%+v %v sent=%d", res, err, sent.Load())
	}
	if !strings.Contains(agentkit.TextOf(m.Requests()[0].Messages[0]), "Tell ops: disk full") {
		t.Fatal("agent prompt not rendered from state")
	}
}

// Std's model nodes run through the Middleware's wrap_model_call hooks,
// as the engine's do (here: a failing first attempt retried).
func TestStdModelNodeUsesMiddleware(t *testing.T) {
	var calls atomic.Int32
	flaky := agentkit.WrapModelCall("flaky", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		if calls.Add(1) == 1 {
			return nil, context.DeadlineExceeded
		}
		return next(ctx, r)
	})
	retry := agentkit.WrapModelCall("retry", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		if resp, err := next(ctx, r); err == nil {
			return resp, nil
		}
		return next(ctx, r)
	})
	m := fake.New(fake.Config{Steps: []fake.Step{say("Oslo")}})
	g := graph.New("mw", "1").State("input", "").State("city", "").
		Model("ask", "Where is {{input}}?", "city", nil).StartFrom("ask").OutputKey("city").Build()
	res, err := compile(t, g, kernelgraph.Options{Exec: kernelgraph.Std{Model: m, Middleware: []agentkit.Middleware{retry, flaky}}}).Run(ctx, "t", "the fjord")
	if err != nil || string(res.Output) != `"Oslo"` || calls.Load() != 2 {
		t.Fatalf("%v %s calls=%d", err, res.Output, calls.Load())
	}
}
