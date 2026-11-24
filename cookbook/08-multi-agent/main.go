// Multi-agent orchestration: sticky-handoff Swarm and concurrent
// ParallelEnsemble synthesis with agentkit/multi.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/multi"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	// 1. Swarm: triage hands off to billing specialist.
	triageM := demo.Model(live, fake.Call("handoff", map[string]any{"agent": "billing", "message": "invoice question"}))
	billingM := demo.Model(live, fake.Reply("Your invoice #42 is paid in full."))
	swarm, err := multi.NewSwarm(
		multi.SwarmMember{Name: "triage", SystemPrompt: "Route requests.", Model: triageM},
		[]multi.SwarmMember{{Name: "billing", Description: "Handles invoices", SystemPrompt: "Answer billing questions.", Model: billingM}},
	)
	if err != nil {
		return err
	}
	res, err := swarm.Chat(ctx, "support-1", "Check invoice #42")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "swarm: %s\n", res.Text())

	// 2. ParallelEnsemble: two specialists answer concurrently, synthesizer merges.
	a1, _ := agentkit.New(demo.Model(live, fake.Reply("Check connection pools.")))
	a2, _ := agentkit.New(demo.Model(live, fake.Reply("Inspect slow queries.")))
	synth, _ := agentkit.New(demo.Model(live, fake.Reply("Consensus: check connection pools and slow queries.")))
	ens, err := multi.ParallelEnsemble(ctx, "How to debug DB latency?",
		[]multi.EnsembleMember{{Name: "infra", Agent: a1}, {Name: "dba", Agent: a2}}, synth)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "ensemble: %s\n", ens.Answer)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
