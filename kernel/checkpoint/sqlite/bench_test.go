package sqlite_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint/sqlite"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func BenchmarkFanoutSQLite(b *testing.B) {
	for _, n := range []int{10, 50, 200} {
		b.Run(fmt.Sprintf("tasks=%d", n), func(b *testing.B) {
			out := kernel.NewReducedChannel("out", kernel.Append[int])
			arg := kernel.NewChannel[int]("arg")
			g := kernel.New(out, arg).
				AddNode("start", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }).
				AddNode("work", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
					return kernel.Update(out.Set([]int{arg.Get(s)})), nil
				}).
				AddEdge(kernel.START, "start").AddEdge("work", kernel.END).
				AddSendEdges("start", func(kernel.State) []kernel.Send {
					ss := make([]kernel.Send, n)
					for i := range ss {
						ss[i] = kernel.Send{Node: "work", Update: []kernel.Write{arg.Set(i)}}
					}
					return ss
				}, "work")
			s, err := sqlite.Open(filepath.Join(b.TempDir(), "bench.db"))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { s.Close() })
			r, err := g.Compile(kernel.WithCheckpointer(s), kernel.WithMaxConcurrency(8))
			if err != nil {
				b.Fatal(err)
			}
			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := r.Invoke(ctx, kernel.Thread(fmt.Sprint(i)), kernel.Values())
				if err != nil || len(out.Get(res.State)) != n {
					b.Fatalf("%v len=%d", err, len(out.Get(res.State)))
				}
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*n), "µs/task")
		})
	}
}

func BenchmarkLongThreadSQLite(b *testing.B) {
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "echo"},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok "+string(c.Input), false), nil
		})
	for _, n := range []int{50, 200} {
		b.Run(fmt.Sprintf("turns=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				steps := make([]fake.Step, 0, n+1)
				for j := 0; j < n; j++ {
					steps = append(steps, fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
						Content: []schema.Block{{Type: schema.BlockText, Text: "Let me check that for you, one moment."},
							{Type: schema.BlockToolUse, ToolCallID: fmt.Sprintf("c%d", j), ToolName: "echo", Input: json.RawMessage(`{"q":"some query text"}`)}}}})
				}
				steps = append(steps, fake.Reply("done"))
				s, err := sqlite.Open(filepath.Join(b.TempDir(), fmt.Sprint("bench", i, ".db")))
				if err != nil {
					b.Fatal(err)
				}
				a, err := agentkit.New(fake.New(fake.Config{Steps: steps}),
					agentkit.WithTools(echo), agentkit.WithMaxSteps(4*n+20), agentkit.WithCheckpointer(s))
				if err != nil {
					s.Close()
					b.Fatal(err)
				}
				b.StartTimer()
				res, err := a.Invoke(context.Background(), "", agentkit.Prompt("go"))
				b.StopTimer()
				s.Close()
				b.StartTimer()
				if err != nil || res.Text() != "done" {
					b.Fatalf("%v %q", err, res.Text())
				}
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*n), "µs/turn")
		})
	}
}
