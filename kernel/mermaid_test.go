package kernel_test

import (
	"context"
	"testing"

	"github.com/threads3/framework/kernel"
)

func TestMermaid(t *testing.T) {
	c := kernel.NewChannel[int]("c")
	nop := func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }
	g := kernel.New(c).
		AddNode("a", nop).
		AddNode("b", nop).
		AddNode("work", nop).
		AddEdge(kernel.START, "a").
		AddEdge("a", "b").
		AddConditionalEdges("b", func(kernel.State) string { return kernel.END }, kernel.END).
		AddSendEdges("b", func(kernel.State) []kernel.Send { return nil })
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	want := `graph TD
	__start__([START])
	a[a]
	b[b]
	work[work]
	__end__([END])
	__start__ --> a
	a --> b
	b -.-> __end__
	b -.->|send| b_send((send))
`
	if got := r.Mermaid(); got != want {
		t.Fatalf("Mermaid:\n%s\nwant:\n%s", got, want)
	}
}
