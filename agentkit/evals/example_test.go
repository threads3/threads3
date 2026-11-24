package evals_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/evals"
	"github.com/threads3/threads3/integrations/model/fake"
)

func ExampleRunner() {
	a, _ := agentkit.New(fake.Script(fake.Reply("Oslo is the capital of Norway.")))
	r := evals.Runner{
		Agent:   a,
		Graders: []evals.Grader{evals.Contains("")},
	}
	rep := r.Run(context.Background(), []evals.Case{
		{ID: "capital", Prompt: "Capital of Norway?", Expected: "Oslo"},
	})
	fmt.Printf("passed=%d/%d\n", rep.PassedCases, rep.TotalCases)
	// Output:
	// passed=1/1
}
