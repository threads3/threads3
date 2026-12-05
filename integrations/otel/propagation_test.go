package otel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

const callerTrace, callerSpan = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"

// An agent invoked under a caller's traceparent joins the caller's trace,
// and a tool sees its own span's traceparent for outgoing requests.
func TestAgentJoinsTheCallersTrace(t *testing.T) {
	c := &collector{t: t}
	srv := httptest.NewServer(http.HandlerFunc(c.handler))
	defer srv.Close()
	e := New(srv.URL, nil, "lib")
	var seen string
	probe := tool.Func(tool.Spec{Name: "probe", Version: "1", Effect: tool.EffectReadOnly, Description: "probe"},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			seen = TraceParent(ctx)
			return tool.TextResult("ok", false), nil
		})
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "probe", Input: json.RawMessage(`{}`)}}}},
		{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	a, err := agent.New(agent.Config{Name: "main", Model: m, Tools: []tool.Tool{probe}, Middleware: []agent.Middleware{e.Middleware()}})
	if err != nil {
		t.Fatal(err)
	}
	// the caller's request, through Propagate
	h := Propagate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := a.Invoke(r.Context(), "t1", agent.Prompt("hi")); err != nil {
			t.Error(err)
		}
	}))
	req := httptest.NewRequest(http.MethodPost, "/chat", nil)
	req.Header.Set("traceparent", "00-"+callerTrace+"-"+callerSpan+"-01")
	h.ServeHTTP(httptest.NewRecorder(), req)
	e.Close()

	var root, toolSpan gotSpan
	for _, s := range c.spans {
		if s.TraceID != callerTrace {
			t.Fatalf("span %s in trace %s, want the caller's", s.Name, s.TraceID)
		}
		switch s.Name {
		case "invoke_agent main":
			root = s
		case "execute_tool probe":
			toolSpan = s
		}
	}
	if root.ParentID != callerSpan {
		t.Fatalf("root parent %q, want the caller's span", root.ParentID)
	}
	if seen != "00-"+callerTrace+"-"+toolSpan.SpanID+"-01" {
		t.Fatalf("TraceParent in the tool = %q (tool span %s)", seen, toolSpan.SpanID)
	}
}

func TestParseTraceparent(t *testing.T) {
	for h, ok := range map[string]bool{
		"00-" + callerTrace + "-" + callerSpan + "-01":              true,
		"00-" + callerTrace + "-" + callerSpan + "-00":              true,
		"01-" + callerTrace + "-" + callerSpan + "-01-future":       true,
		"00-" + callerTrace + "-" + callerSpan + "-01-extra":        false,
		"ff-" + callerTrace + "-" + callerSpan + "-01":              false,
		"00-00000000000000000000000000000000-" + callerSpan + "-01": false,
		"00-" + callerTrace + "-0000000000000000-01":                false,
		"00-" + callerTrace[:30] + "-" + callerSpan + "-01":         false,
		"00-" + callerTrace + "-" + callerSpan + "-zz":              false,
		"": false,
	} {
		if _, got := parseTraceparent(h); got != ok {
			t.Errorf("parseTraceparent(%q) = %v, want %v", h, got, ok)
		}
	}
	if ContextWithParent(context.Background(), "junk").Value(spanCtxKey{}) != nil {
		t.Fatal("a malformed header changed the context")
	}
}
