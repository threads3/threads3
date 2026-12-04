package flow_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/flow"
	"github.com/threads3/threads3/log"
)

func Example() {
	type State struct {
		Topic string   `json:"topic"`
		Notes []string `json:"notes" reduce:"append"`
	}
	g := flow.NewStateGraph[State]().
		AddNode("research", func(_ context.Context, s State) (State, error) {
			return State{Notes: []string{"note about " + s.Topic}}, nil
		}).
		AddEdge(flow.START, "research")
	r, err := g.Compile()
	if err != nil {
		panic(err)
	}
	res, err := r.Invoke(context.Background(), log.NewMemory(), "research-1", r.Input(State{Topic: "durable execution"}))
	if err != nil {
		panic(err)
	}
	fmt.Println(res.Out.Notes[0])
	// Output: note about durable execution
}
