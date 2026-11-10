package kernel_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/threads3/framework/kernel"
)

// Fan-out: one superstep runs N parallel tasks (LangGraph Send). The
// benchmark is the whole run on the in-memory saver; the langgraph side
// is tools/bench/fanout.py run against langgraph 1.0.2.
func BenchmarkFanout(b *testing.B) {
	for _, n := range []int{10, 50, 200} {
		b.Run(fmt.Sprintf("tasks=%d", n), func(b *testing.B) {
			var out = kernel.NewReducedChannel("out", kernel.Append[int])
			var arg = kernel.NewChannel[int]("arg")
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
				})
			r, err := g.Compile()
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := r.Invoke(context.Background(), kernel.Thread(fmt.Sprint("t", i)), kernel.Values())
				if err != nil {
					b.Fatal(err)
				}
				if len(out.Get(res.State)) != n {
					b.Fatalf("got %d results, want %d", len(out.Get(res.State)), n)
				}
			}
			b.ReportMetric(0, "task")
			b.ReportMetric(float64(b.Elapsed())/float64(b.N*n), "ns/task")
		})
	}
}
