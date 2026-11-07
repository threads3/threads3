package kernel_test

import (
	"context"
	"fmt"

	"github.com/threads3/framework/kernel"
)

// A typed struct state: `reduce` tags pick how parallel writes merge.
type Plan struct {
	Steps []string `json:"steps" reduce:"append"`
	Cost  int      `json:"cost" reduce:"sum"`
	OK    string   `json:"ok"`
}

func ExampleNewStateGraph() {
	g := kernel.NewStateGraph[Plan]().
		AddNode("research", func(_ context.Context, s Plan) (Plan, error) {
			return Plan{Steps: []string{"research"}, Cost: 2}, nil
		}).
		AddNode("write", func(_ context.Context, s Plan) (Plan, error) {
			return Plan{Steps: []string{"write"}, Cost: 3}, nil
		}).
		AddNode("review", func(ctx context.Context, s Plan) (Plan, error) {
			verdict, err := kernel.InterruptAs[string](ctx, "approve the draft?")
			if err != nil {
				return Plan{}, err // pauses the thread
			}
			return Plan{OK: verdict}, nil
		}).
		AddEdge(kernel.START, "research").
		AddEdge(kernel.START, "write"). // research and write run in parallel
		AddEdge("research", "review").
		AddEdge("write", "review")
	r, _ := g.Compile()

	ctx := context.Background()
	thread := kernel.Thread("doc-1")
	s, pending, _ := r.Run(ctx, thread, r.Input(Plan{}))
	fmt.Println(s.Steps, s.Cost, string(pending[0].Value))

	s, _, _ = r.Run(ctx, thread, kernel.Resume("yes"))
	fmt.Println(s.OK)
	// Output:
	// [research write] 5 "approve the draft?"
	// yes
}

func ExampleRunnable_Events() {
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	g := kernel.New(count).
		AddNode("inc", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			kernel.Emit(ctx, "working")
			return kernel.Update(count.Set(1)), nil
		}).
		AddEdge(kernel.START, "inc").
		AddConditionalEdges("inc", func(s kernel.State) string {
			if count.Get(s) < 3 {
				return "inc"
			}
			return kernel.END
		})
	r, _ := g.Compile()
	for ev, err := range r.Events(context.Background(), kernel.Thread("t"), kernel.Values()) {
		if err != nil {
			panic(err)
		}
		if ev.Kind == kernel.EventUpdates {
			fmt.Println(ev.Node, "wrote", string(ev.Writes[0].Value))
		}
	}
	// Output:
	// inc wrote 1
	// inc wrote 1
	// inc wrote 1
}
