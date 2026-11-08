package kernel_test

import (
	"context"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
)

// UpdateState with asNode starts a thread that has no checkpoint: the run
// continues from asNode's edges with the seeded state.
func TestUpdateStateSeedsNewThread(t *testing.T) {
	log := kernel.NewReducedChannel("log", kernel.Append[string])
	g := kernel.New(log).
		AddNode("a", func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.Update(log.Set([]string{"a"})), nil
		}).
		AddNode("b", func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.Update(log.Set([]string{"b"})), nil
		}).
		AddEdge(kernel.START, "a").AddEdge("a", "b")
	r := must(t, g, kernel.WithCheckpointer(checkpoint.NewMemory()))
	ctx := context.Background()
	if _, err := r.UpdateState(ctx, kernel.Thread("t"), "a", log.Set([]string{"seed"})); err != nil {
		t.Fatal(err)
	}
	res, err := r.Invoke(ctx, kernel.Thread("t"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := log.Get(res.State); len(got) != 2 || got[0] != "seed" || got[1] != "b" {
		t.Fatalf("log = %v", got)
	}
	if _, err := r.UpdateState(ctx, kernel.Thread("u"), "", log.Set([]string{"x"})); err != kernel.ErrNoThread {
		t.Fatalf("without asNode: %v", err)
	}
}
