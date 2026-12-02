package agentkit_test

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

// BenchmarkLongThread: one Invoke of n tool-call turns on the in-memory
// saver (SQLite benchmarks live in kernel/checkpoint/sqlite).
func BenchmarkLongThread(b *testing.B) {
	benchLongThread(b, "memory", []int{50, 200, 800}, nil)
}

// BenchmarkLongThreadSessionLog: the same with every request and reply
// recorded into an in-memory session log (WithSessionLog).
func BenchmarkLongThreadSessionLog(b *testing.B) {
	benchLongThread(b, "memory+sessionlog", []int{50, 200, 800}, func() []agentkit.Option {
		return []agentkit.Option{agentkit.WithSessionLog(agentkit.NewSessionLog(session.NewMemory()))}
	})
}

// BenchmarkLongThreadSessionStore: the thread runs on the session log
// itself (WithSessionStore) — the log is the only persistence, no
// checkpoint snapshots at all. This is the architecture where write
// cost stays constant as the conversation grows.
func BenchmarkLongThreadSessionStore(b *testing.B) {
	benchLongThread(b, "sessionstore", []int{50, 200, 800}, func() []agentkit.Option {
		return []agentkit.Option{agentkit.WithSessionStore(session.NewMemory())}
	})
}

func benchLongThread(b *testing.B, saver string, sizes []int, extra func() []agentkit.Option) {
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "echo"},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok "+string(c.Input), false), nil
		})
	for _, n := range sizes {
		b.Run(fmt.Sprintf("saver=%s/turns=%d", saver, n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				steps := make([]fake.Step, 0, n+1)
				for j := 0; j < n; j++ {
					steps = append(steps, fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
						Content: []schema.Block{{Type: schema.BlockText, Text: "Let me check that for you, one moment."},
							{Type: schema.BlockToolUse, ToolCallID: fmt.Sprintf("c%d", j), ToolName: "echo", Input: json.RawMessage(`{"q":"some query text"}`)}}}})
				}
				steps = append(steps, text("done"))
				opts := []agentkit.Option{agentkit.WithTools(echo), agentkit.WithMaxSteps(4*n + 20)}
				if extra != nil {
					opts = append(opts, extra()...)
				}
				a, err := agentkit.New(fake.New(fake.Config{Steps: steps}), opts...)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				res, err := a.Invoke(context.Background(), "", agentkit.Prompt("go"))
				b.StopTimer()
				b.StartTimer()
				if err != nil || res.Text() != "done" {
					b.Fatalf("%v %q", err, res.Text())
				}
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*n), "µs/turn")
		})
	}
}
