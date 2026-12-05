package otel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// Library mode: a run is a trace with an invoke_agent root, chat and
// execute_tool children; a sub-agent called from a tool nests under the
// tool's span in the same trace.
func TestMiddlewareTracesAgentRuns(t *testing.T) {
	c := &collector{t: t}
	srv := httptest.NewServer(http.HandlerFunc(c.handler))
	defer srv.Close()
	e := New(srv.URL, nil, "lib")
	mw := e.Middleware()
	ctx := context.Background()

	reply := func(content ...schema.Block) fake.Step {
		stop := schema.StopEndTurn
		for _, b := range content {
			if b.Type == schema.BlockToolUse {
				stop = schema.StopToolUse
			}
		}
		return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: stop, Content: content,
			Usage: &schema.Usage{InputTokens: 10, OutputTokens: 5, Known: true}}}
	}
	childModel := fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "small"}, Steps: []fake.Step{reply(schema.Block{Type: schema.BlockText, Text: "child answer"})}})
	child, _ := agent.New(agent.Config{Name: "child", Model: childModel, Middleware: []agent.Middleware{mw}})
	ask := tool.Func(tool.Spec{Name: "ask_child", Version: "1", Effect: tool.EffectReadOnly, Description: "ask"},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			res, err := child.Run(ctx, "sub question")
			if err != nil {
				return tool.Result{}, err
			}
			return tool.TextResult(res.Text(), false), nil
		})
	temp := 0.3
	m := fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "big"}, Steps: []fake.Step{
		reply(schema.Block{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "ask_child", Input: json.RawMessage(`{}`)}),
		reply(schema.Block{Type: schema.BlockText, Text: "done"}),
	}})
	a, err := agent.New(agent.Config{Name: "main", Model: m, Tools: []tool.Tool{ask}, Middleware: []agent.Middleware{mw}, Temperature: &temp})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t1", agent.Prompt("hello secret question")); err != nil {
		t.Fatal(err)
	}
	e.Close()

	byName := map[string][]gotSpan{}
	traces := map[string]bool{}
	for _, s := range c.spans {
		byName[s.Name] = append(byName[s.Name], s)
		traces[s.TraceID] = true
	}
	root, tool1, childRoot := byName["invoke_agent main"], byName["execute_tool ask_child"], byName["invoke_agent child"]
	if len(root) != 1 || len(byName["chat big"]) != 2 || len(tool1) != 1 || len(childRoot) != 1 || len(byName["chat small"]) != 1 || len(traces) != 1 {
		t.Fatalf("spans %v traces %d", keysOf(byName), len(traces))
	}
	if root[0].ParentID != "" || tool1[0].ParentID != root[0].SpanID || byName["chat big"][0].ParentID != root[0].SpanID {
		t.Fatal("main agent span tree")
	}
	if childRoot[0].ParentID != tool1[0].SpanID || byName["chat small"][0].ParentID != childRoot[0].SpanID {
		t.Fatal("the sub-agent does not nest under the tool span")
	}
	chat := byName["chat big"][0].Attrs
	if chat["gen_ai.provider.name"] != "fake" || chat["gen_ai.request.model"] != "big" || chat["gen_ai.usage.input_tokens"] != "10" ||
		chat["gen_ai.request.temperature"] != 0.3 || chat["gen_ai.conversation.id"] != "t1" || chat["gen_ai.agent.name"] != "main" {
		t.Fatalf("chat attrs %+v", chat)
	}
	if tool1[0].Attrs["gen_ai.tool.call.id"] != "c1" {
		t.Fatalf("tool attrs %+v", tool1[0].Attrs)
	}
	for _, s := range c.spans {
		for k, v := range s.Attrs {
			if vs, ok := v.(string); ok && (strings.Contains(vs, "secret") || strings.Contains(vs, "answer")) {
				t.Fatalf("content leaked in %s=%v", k, v)
			}
		}
	}
}

func keysOf(m map[string][]gotSpan) []string {
	var out []string
	for k, v := range m {
		out = append(out, k+"×"+string(rune('0'+len(v))))
	}
	return out
}
