package kernel_test

import (
	"context"
	"strings"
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

func TestTopology(t *testing.T) {
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	g := kernel.New(count).
		AddNode("a", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }).
		AddNode("b", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }).
		AddEdge(kernel.START, "a").
		AddConditionalEdges("a", func(kernel.State) string { return "b" }, "b", kernel.END)
	topo := g.Topology()
	if len(topo.Nodes) != 4 || topo.Nodes[0] != kernel.START || topo.Nodes[3] != kernel.END {
		t.Fatalf("nodes: %v", topo.Nodes)
	}
	kinds := map[string]int{}
	for _, e := range topo.Edges {
		kinds[e.Kind]++
	}
	if kinds["static"] != 1 || kinds["conditional"] != 2 {
		t.Fatalf("edges: %+v", topo.Edges)
	}
}

// Declared send targets are drawn and enforced.
func TestSendTargetsAreDrawnAndChecked(t *testing.T) {
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	nop := func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }
	g := kernel.New(count).AddNode("work", nop).AddNode("other", nop).
		AddSendEdges(kernel.START, func(kernel.State) []kernel.Send { return []kernel.Send{{Node: "other"}} }, "work")
	topo := g.Topology()
	if len(topo.Edges) != 1 || topo.Edges[0].To != "work" || topo.Edges[0].Kind != "send" {
		t.Fatalf("edges: %+v", topo.Edges)
	}
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Invoke(context.Background(), kernel.Thread("t"), kernel.Values()); err == nil || !strings.Contains(err.Error(), `addressed "other"`) {
		t.Fatalf("expected the send to be refused: %v", err)
	}
	if _, err := kernel.New(count).AddNode("work", nop).
		AddSendEdges(kernel.START, func(kernel.State) []kernel.Send { return nil }, "missing").Compile(); err == nil {
		t.Fatal("an unknown send target must fail at Compile")
	}
}
