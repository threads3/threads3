package kernel_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
)

// A fan-in node reached by branches of different lengths runs once per
// branch by default; WithDefer makes it wait for the last branch and run
// once (LangGraph's defer=True).
func TestDeferredFanIn(t *testing.T) {
	step := func(name string) kernel.Node {
		return func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.Update(log.Set([]string{name})), nil
		}
	}
	build := func(opts ...kernel.NodeOption) *kernel.Runnable {
		g := kernel.New(log).
			AddNode("a", step("a")).AddNode("b", step("b")).AddNode("b2", step("b2")).
			AddNode("join", step("join"), opts...).
			AddEdge(kernel.START, "a").AddEdge(kernel.START, "b").AddEdge("b", "b2").
			AddEdge("a", "join").AddEdge("b2", "join").AddEdge("join", kernel.END)
		return must(t, g, kernel.WithCheckpointer(checkpoint.NewMemory()))
	}
	run := func(r *kernel.Runnable) string {
		res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(log.Get(res.State))
	}
	if got := run(build()); got != "[a b join b2 join]" {
		t.Fatalf("without defer: %s", got)
	}
	if got := run(build(kernel.WithDefer())); got != "[a b b2 join]" {
		t.Fatalf("with defer: %s", got)
	}
}

// A deferred task held back is durable: an interrupt in a slower branch
// pauses the thread, and after the resume the deferred node runs once.
func TestDeferredSurvivesAnInterrupt(t *testing.T) {
	step := func(name string) kernel.Node {
		return func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.Update(log.Set([]string{name})), nil
		}
	}
	g := kernel.New(log).
		AddNode("a", step("a")).
		AddNode("b", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			if _, err := kernel.Interrupt(ctx, "ok?"); err != nil {
				return nil, err
			}
			return kernel.Update(log.Set([]string{"b"})), nil
		}).
		AddNode("b2", step("b2")).
		AddNode("join", step("join"), kernel.WithDefer()).
		AddEdge(kernel.START, "a").AddEdge(kernel.START, "b").AddEdge("b", "b2").
		AddEdge("a", "join").AddEdge("b2", "join")
	r := must(t, g, kernel.WithCheckpointer(checkpoint.NewMemory()))
	res, err := r.Invoke(ctx, kernel.Thread("i"), kernel.Values())
	if err != nil || len(res.Interrupts) != 1 {
		t.Fatalf("pause: %v %+v", err, res)
	}
	if res, err = r.Invoke(ctx, kernel.Thread("i"), kernel.Resume(true)); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(log.Get(res.State)); got != "[a b b2 join]" {
		t.Fatalf("log = %s", got)
	}
}
