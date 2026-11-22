package kernel_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/sqlite"
)

// benchSaver is a checkpointer for the benchmarks: process memory (the
// kernel alone; compare with LangGraph's in-memory saver) or a SQLite file
// (durable threads: every task outcome is on disk as it ends).
func benchSaver(b *testing.B, kind string) checkpoint.Saver {
	if kind == "memory" {
		return checkpoint.NewMemory()
	}
	s, err := sqlite.Open(filepath.Join(b.TempDir(), "bench.db"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	return s
}

// Fan-out: one superstep runs N parallel tasks (LangGraph Send), the whole
// run per iteration; the langgraph side is tools/bench/fanout.py run
// against langgraph 1.0.2 (in-memory).
func BenchmarkFanout(b *testing.B) {
	for _, saver := range []string{"memory", "sqlite"} {
		for _, n := range []int{10, 50, 200} {
			b.Run(fmt.Sprintf("saver=%s/tasks=%d", saver, n), func(b *testing.B) {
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
				r, err := g.Compile(kernel.WithCheckpointer(benchSaver(b, saver)))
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
}
