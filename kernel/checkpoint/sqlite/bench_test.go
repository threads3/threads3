package sqlite_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint/sqlite"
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
