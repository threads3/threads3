package deep_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// BenchmarkDeepLongThread: one Invoke of n tool-call turns through the
// whole default deep stack (planning, files, summarization, skills,
// prompt caching, …) on the in-memory saver — the harness' own cost per
// turn, without a model or a database.
func BenchmarkDeepLongThread(b *testing.B) {
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "echo"},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok "+string(c.Input), false), nil
		})
	for _, n := range []int{50, 200, 800} {
		b.Run(fmt.Sprintf("turns=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				steps := make([]fake.Step, 0, n+1)
				for j := 0; j < n; j++ {
					steps = append(steps, fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
						Content: []schema.Block{{Type: schema.BlockText, Text: "Let me check that for you, one moment."},
							{Type: schema.BlockToolUse, ToolCallID: fmt.Sprintf("c%d", j), ToolName: "echo", Input: json.RawMessage(`{"q":"some query text"}`)}}}})
				}
				steps = append(steps, text("done"))
				a, err := deep.New(fake.New(fake.Config{Steps: steps}), deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithTools(echo),
					deep.WithAgentOptions(agentkit.WithMaxSteps(8*n+40)))
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				res, err := a.Invoke(context.Background(), "", agentkit.Prompt("go"))
				if err != nil || res.Text() != "done" {
					b.Fatalf("%v %q", err, res.Text())
				}
				b.StopTimer()
				a.Close()
				b.StartTimer()
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*n), "µs/turn")
		})
	}
}
