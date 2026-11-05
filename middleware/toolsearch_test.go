package middleware_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/middleware/mwtest"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/tool"
)

func TestToolSearch(t *testing.T) {
	ts := middleware.ToolSearch{Threshold: 3, Always: []string{"read_file"}}
	var defs []model.ToolDef
	for _, n := range []string{"read_file", "tool_search", "send_email", "create_invoice", "query_weather", "list_orders"} {
		defs = append(defs, model.ToolDef{Name: n, Description: "does " + strings.ReplaceAll(n, "_", " ")})
	}
	st := runtime.NewState()
	c := &runtime.ModelCall{Request: &model.Request{Tools: defs}, State: st}
	if err := ts.BeforeModel(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	if len(c.Request.Tools) != 2 {
		t.Fatalf("offered: %+v", c.Request.Tools)
	}
	search := ts.Tools()[0]
	out, err := search.Execute(context.Background(), tool.Call{Input: json.RawMessage(`{"query":"invoice"}`), State: st})
	if err != nil || out.IsError || !strings.Contains(out.Content[0].Text, "create_invoice") {
		t.Fatalf("search: %+v %v", out, err)
	}
	c2 := &runtime.ModelCall{Request: &model.Request{Tools: defs}, State: st}
	_ = ts.BeforeModel(context.Background(), c2)
	names := fmt.Sprint(c2.Request.Tools)
	if !strings.Contains(names, "create_invoice") || strings.Contains(names, "send_email") {
		t.Fatalf("after loading: %s", names)
	}
	mwtest.Check(t, []runtime.Middleware{ts}, mwtest.DefaultCases()...)
}
