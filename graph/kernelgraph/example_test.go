package kernelgraph_test

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/graph/kernelgraph"
)

func ExampleCompile() {
	// A refund workflow: compute the amount, ask a human above a threshold.
	g := graph.New("refund", "1").State("input", "").State("amount", "").State("approved", "").State("result", "").
		Compute("price", "price", "amount",
			graph.Edge{To: "approve", When: &graph.Cond{Key: "amount", Op: "gt", Value: json.RawMessage(`100`)}},
			graph.Edge{To: "pay"}).
		Interrupt("approve", "approved", graph.Edge{To: "pay"}).
		Compute("pay", "pay", "result").
		StartFrom("price").OutputKey("result").Build()
	funcs := map[string]graph.Func{
		"price": func(context.Context, map[string]json.RawMessage) (json.RawMessage, error) {
			return json.RawMessage(`250`), nil
		},
		"pay": func(_ context.Context, st map[string]json.RawMessage) (json.RawMessage, error) {
			return json.Marshal("refunded " + string(st["amount"]))
		},
	}
	wf, _ := kernelgraph.Compile(g, kernelgraph.Options{Funcs: funcs})

	ctx := context.Background()
	res, _ := wf.Run(ctx, "order-17", "refund my order")
	var p kernelgraph.Pause
	json.Unmarshal(res.Interrupts[0].Value, &p)
	fmt.Println("waiting at", p.Node)

	res, _ = wf.Resume(ctx, "order-17", kernelgraph.Answer(res, json.RawMessage(`true`)))
	fmt.Println(res.Text)
	// Output:
	// waiting at approve
	// refunded 250
}
