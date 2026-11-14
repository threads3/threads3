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

// The functional API: a workflow as one function; tasks are journaled, so
// the re-run after the pause does not write the draft again.
func ExampleNewEntrypoint() {
	draft := kernel.NewTask("draft", func(_ context.Context, topic string) (string, error) {
		fmt.Println("drafting", topic)
		return "a short essay on " + topic, nil
	})
	wf, _ := kernel.NewEntrypoint("essay", func(ctx context.Context, topic string) (string, error) {
		text, err := draft.Call(ctx, topic)
		if err != nil {
			return "", err
		}
		ok, err := kernel.InterruptAs[bool](ctx, "publish?")
		if err != nil {
			return "", err // pauses the thread
		}
		if !ok {
			return "rejected", nil
		}
		return text, nil
	})
	ctx := context.Background()
	thread := kernel.Thread("essay-1")
	_, pending, _ := wf.Invoke(ctx, thread, "rivers")
	fmt.Println(string(pending[0].Value))
	out, _, _ := wf.Resume(ctx, thread, true)
	fmt.Println(out)
	// Output:
	// drafting rivers
	// "publish?"
	// a short essay on rivers
}
