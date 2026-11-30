package agentkit_test

// Cold-invoke cost: the production pattern — a server where a thread with
// n turns of history gets one more invocation from a fresh agent (nothing
// cached). History is built once per size outside the timer; the loop
// measures only cold invocations on it (each adds one turn — negligible
// drift at these sizes).
import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/tool"
)

func toolEcho(tb testing.TB) tool.Tool {
	tb.Helper()
	return tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "echo"},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok "+string(c.Input), false), nil
		})
}

// buildThread stores n turns of history on a fresh store: text turns, or
// one tool call per turn when tools is set.
func buildThread(tb testing.TB, n int, tools bool) session.Store {
	tb.Helper()
	store := session.NewMemory()
	var hist []fake.Step
	opts := []agentkit.Option{agentkit.WithSessionStore(store), agentkit.WithMaxSteps(8*n + 20)}
	if tools {
		opts = append(opts, agentkit.WithTools(toolEcho(tb)))
	}
	for j := 0; j < n; j++ {
		if tools {
			hist = append(hist,
				fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
					Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: fmt.Sprintf("c%d", j), ToolName: "echo", Input: json.RawMessage(`{"q":"x"}`)}}}},
				fake.Reply(fmt.Sprintf("turn %d done, with some trailing answer text", j)))
		} else {
			hist = append(hist, fake.Reply(fmt.Sprintf("turn %d answer with a bit of text", j)))
		}
	}
	a, err := agentkit.New(fake.New(fake.Config{Steps: hist}), opts...)
	if err != nil {
		tb.Fatal(err)
	}
	for j := 0; j < n; j++ {
		if _, err := a.Invoke(context.Background(), "t", agentkit.Prompt(fmt.Sprintf("question number %d", j))); err != nil {
			tb.Fatal(err)
		}
	}
	return store
}

func benchColdInvoke(b *testing.B, tools bool) {
	for _, n := range []int{50, 200, 800} {
		b.Run(fmt.Sprintf("turns=%d", n), func(b *testing.B) {
			store := buildThread(b, n, tools)
			opts := []agentkit.Option{agentkit.WithSessionStore(store)}
			if tools {
				opts = append(opts, agentkit.WithTools(toolEcho(b)))
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				a, err := agentkit.New(fake.Script(fake.Reply("next")), opts...)
				if err != nil {
					b.Fatal(err)
				}
				res, err := a.Invoke(context.Background(), "t", agentkit.Prompt("one more"))
				if err != nil || res.Text() != "next" {
					b.Fatalf("%v %q", err, res.Text())
				}
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N), "µs/invoke")
		})
	}
}

func BenchmarkColdInvokeSession(b *testing.B)      { benchColdInvoke(b, false) }
func BenchmarkColdInvokeSessionTools(b *testing.B) { benchColdInvoke(b, true) }
