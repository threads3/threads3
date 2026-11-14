package prebuilt_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/tool"
)

func manyTools(n int) []tool.Tool {
	var out []tool.Tool
	for i := range n {
		name := fmt.Sprintf("tool_%02d", i)
		out = append(out, tool.Func(tool.Spec{Name: name, Version: "1", Effect: tool.EffectReadOnly, Description: "does " + name},
			func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil }))
	}
	return out
}

func offered(r *model.Request) []string {
	var out []string
	for _, d := range r.Tools {
		out = append(out, d.Name)
	}
	return out
}

func TestLLMToolSelectorPicksOncePerUserMessage(t *testing.T) {
	selector := fake.New(fake.Config{Steps: []fake.Step{text(`["tool_03","tool_07"]`), text(`["tool_01"]`)}})
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"a", "tool_03", `{}`}), text("one"), text("two")}})
	a, _ := agentkit.New(m, agentkit.WithTools(manyTools(20)...), agentkit.WithMiddleware(
		prebuilt.LLMToolSelector(prebuilt.ToolSelectorConfig{Model: selector, Always: []string{"tool_19"}})))
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("second")); err != nil {
		t.Fatal(err)
	}
	reqs := m.Requests()
	if !slices.Equal(offered(reqs[0]), []string{"tool_03", "tool_07", "tool_19"}) || !slices.Equal(offered(reqs[1]), offered(reqs[0])) {
		t.Fatalf("first run tools: %v / %v", offered(reqs[0]), offered(reqs[1]))
	}
	if !slices.Equal(offered(reqs[2]), []string{"tool_01", "tool_19"}) || len(selector.Requests()) != 2 {
		t.Fatalf("second run tools %v, selections %d", offered(reqs[2]), len(selector.Requests()))
	}
}

func TestToolSearchLoadsHiddenTools(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"s", "tool_search", `{"query":"tool_12"}`}), calls([3]string{"u", "tool_12", `{}`}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(manyTools(25)...), agentkit.WithMiddleware(prebuilt.ToolSearch(prebuilt.ToolSearchConfig{Always: []string{"tool_00"}})))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	reqs := m.Requests()
	if !slices.Equal(offered(reqs[0]), []string{"tool_00", "tool_search"}) {
		t.Fatalf("first request: %v", offered(reqs[0]))
	}
	if !slices.Contains(offered(reqs[1]), "tool_12") || len(offered(reqs[1])) != 3 {
		t.Fatalf("after search: %v", offered(reqs[1]))
	}
	if rs := results(res); rs[1].IsError {
		t.Fatalf("loaded tool call failed: %+v", rs[1])
	}
}

// Tools marked to defer stay hidden however few there are, until searched.
func TestToolSearchDeferredMarks(t *testing.T) {
	ts := manyTools(3)
	marked := tool.Func(tool.Spec{Name: "create_issue", Version: "1", Effect: tool.EffectReadOnly, Description: "Create a Linear issue",
		InputSchema: json.RawMessage(`{"type":"object"}`), DeferLoading: true},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"s", "tool_search", `{"query":"linear issue"}`}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(append(ts, marked)...),
		agentkit.WithMiddleware(prebuilt.ToolSearch(prebuilt.ToolSearchConfig{Defer: []string{"tool_02"}})))
	if _, err := a.Invoke(ctx, "", agentkit.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	reqs := m.Requests()
	if got := offered(reqs[0]); !slices.Equal(got, []string{"tool_00", "tool_01", "tool_search"}) {
		t.Fatalf("first request: %v", got)
	}
	if !slices.Contains(offered(reqs[1]), "create_issue") || slices.Contains(offered(reqs[1]), "tool_02") {
		t.Fatalf("after search: %v", offered(reqs[1]))
	}
}

func TestSelectionContracts(t *testing.T) {
	tools := manyTools(30)
	cases := mwtest.DefaultCases()
	for i := range cases {
		cases[i].Tools = tools
	}
	selector := fake.New(fake.Config{Steps: []fake.Step{text(`["tool_01"]`), text(`["tool_01"]`), text(`["tool_01"]`), text(`["tool_01"]`),
		text(`["tool_01"]`), text(`["tool_01"]`), text(`["tool_01"]`), text(`["tool_01"]`)}})
	for _, mw := range []agentkit.Middleware{
		prebuilt.LLMToolSelector(prebuilt.ToolSelectorConfig{Model: selector}),
		prebuilt.ToolSearch(prebuilt.ToolSearchConfig{}),
	} {
		t.Run(mw.Name(), func(t *testing.T) { mwtest.Check(t, mw, cases...) })
	}
}
