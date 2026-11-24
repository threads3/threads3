package multi_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/multi"
	"github.com/threads3/threads3/integrations/model/fake"
)

func ExampleParallelEnsemble() {
	a1, _ := agentkit.New(fake.Script(fake.Reply("Use indexes.")))
	a2, _ := agentkit.New(fake.Script(fake.Reply("Batch writes.")))
	synth, _ := agentkit.New(fake.Script(fake.Reply("Use indexes and batch writes.")))
	res, err := multi.ParallelEnsemble(context.Background(), "Speed up SQL?",
		[]multi.EnsembleMember{{Name: "a1", Agent: a1}, {Name: "a2", Agent: a2}}, synth)
	if err != nil {
		panic(err)
	}
	fmt.Println(res.Answer)
	// Output:
	// Use indexes and batch writes.
}
