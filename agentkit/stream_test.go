package agentkit_test

import (
	"context"
	"sync"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/tool"
)

func TestStreamViews(t *testing.T) {
	look := tool.Func(tool.Spec{Name: "look", Version: "1", Effect: tool.EffectReadOnly, Description: "look"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("seen", false), nil })
	newAgent := func() *agentkit.Agent {
		m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "look", `{}`}), text("all done")}})
		a, _ := agentkit.New(m, agentkit.WithTools(look))
		return a
	}
	var names []string
	for tc, err := range agentkit.ToolCalls(newAgent().Stream(ctx, "", agentkit.Prompt("go"))) {
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, tc.Call.ToolName)
	}
	if len(names) != 1 || names[0] != "look" {
		t.Fatalf("tool calls %v", names)
	}
	for ev, err := range agentkit.Only(newAgent().Stream(ctx, "", agentkit.Prompt("go")), agentkit.EventMessage) {
		if err != nil || ev.Kind != agentkit.EventMessage {
			t.Fatalf("%v %v", ev.Kind, err)
		}
	}
	chs := agentkit.Tee(newAgent().Stream(ctx, "", agentkit.Prompt("go")), 2, 4)
	var wg sync.WaitGroup
	counts := make([]int, 2)
	for i, ch := range chs {
		wg.Go(func() {
			for range ch {
				counts[i]++
			}
		})
	}
	wg.Wait()
	if counts[0] == 0 || counts[0] != counts[1] {
		t.Fatalf("tee counts %v", counts)
	}
}

// Tool call input streams as EventToolCallDelta fragments that join into
// the finished call's input.
func TestStreamToolCallDeltas(t *testing.T) {
	look := tool.Func(tool.Spec{Name: "look", Version: "1", Effect: tool.EffectReadOnly, Description: "look"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("seen", false), nil })
	input := `{"path":"a/very/long/path/to/a/file.txt","line":12}`
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "look", input}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(look))
	var joined string
	var frags int
	for ev, err := range agentkit.Only(a.Stream(ctx, "", agentkit.Prompt("go")), agentkit.EventToolCallDelta) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.ToolCall == nil || ev.ToolCall.ID != "c1" || ev.ToolCall.Name != "look" {
			t.Fatalf("delta %+v", ev.ToolCall)
		}
		joined += ev.Text
		frags++
	}
	if joined != input || frags < 3 {
		t.Fatalf("joined %q in %d fragments", joined, frags)
	}
}
