package agentkit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// TestLongThreadMemoryIsLinear: the bytes a long thread allocates grow
// linearly with its turns — a step extends the message list instead of
// re-encoding (or copying) the whole history. 4× the turns may cost at
// most 6× the bytes (linear = 4, quadratic = 16).
func TestLongThreadMemoryIsLinear(t *testing.T) {
	if testing.Short() {
		t.Skip("long thread")
	}
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "echo"},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok "+string(c.Input), false), nil
		})
	alloc := func(n int) uint64 {
		steps := make([]fake.Step, 0, n+1)
		for j := 0; j < n; j++ {
			steps = append(steps, fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
				Content: []schema.Block{{Type: schema.BlockText, Text: "Let me check that for you, one moment."},
					{Type: schema.BlockToolUse, ToolCallID: fmt.Sprintf("c%d", j), ToolName: "echo", Input: json.RawMessage(`{"q":"some query text"}`)}}}})
		}
		steps = append(steps, text("done"))
		a, err := agentkit.New(fake.New(fake.Config{Steps: steps}), agentkit.WithTools(echo), agentkit.WithMaxSteps(4*n+20))
		if err != nil {
			t.Fatal(err)
		}
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		res, err := a.Invoke(context.Background(), "", agentkit.Prompt("go"))
		runtime.ReadMemStats(&after)
		if err != nil || res.Text() != "done" {
			t.Fatalf("%v %q", err, res.Text())
		}
		return after.TotalAlloc - before.TotalAlloc
	}
	small, large := alloc(100), alloc(400)
	if ratio := float64(large) / float64(small); ratio > 6 {
		t.Fatalf("100 turns: %d B, 400 turns: %d B (×%.1f): allocation grows faster than the thread", small, large, ratio)
	}
}
