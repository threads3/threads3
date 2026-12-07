// Multi-agent teams: an ensemble (parallel + merge) and a swarm-style
// same-thread transfer. Fake models by default; -live uses a real provider.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/team"
	"github.com/threads3/threads3/tool"
)

func basicAgent(live bool, store log.Store, tools []tool.Tool, steps ...fake.Step) (*agent.Agent, error) {
	return agent.New(agent.Config{Model: demo.Model(live, steps...), Store: store, Tools: tools})
}

func run(ctx context.Context, live bool, out io.Writer) error {
	// Ensemble = parallel independent answers plus a deterministic merge.
	ensembleStore := log.NewMemory()
	researcher, err := basicAgent(live, ensembleStore, nil, fake.Reply("research: durable execution matters"))
	if err != nil {
		return err
	}
	critic, err := basicAgent(live, ensembleStore, nil, fake.Reply("critic: mention recovery cost"))
	if err != nil {
		return err
	}
	ensemble, err := durable.Run(ctx, log.NewMemory(), "ensemble", func(c durable.Ctx) (team.Result, error) {
		return team.Parallel("ensemble", func(rs []team.Result) (team.Result, error) {
			parts := make([]string, 0, len(rs))
			for _, r := range rs {
				parts = append(parts, r.Output)
			}
			return team.Result{Output: strings.Join(parts, " | ")}, nil
		}, researcher, critic)(c, "assess durable agents")
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "ensemble: %s\n", ensemble.Out.Output)

	// Swarm = sticky same-thread transfer. The router dispatches later input
	// to the latest handoff target.
	swarmStore := log.NewMemory()
	specialist, err := basicAgent(live, swarmStore, nil, fake.Reply("specialist: use exactly-once effects"))
	if err != nil {
		return err
	}
	triage, err := basicAgent(live, swarmStore, []tool.Tool{team.Transfer("specialist", team.FullHistory())},
		fake.CallID("transfer-1", "transfer_to_specialist", map[string]any{"reason": "durable execution question"}))
	if err != nil {
		return err
	}
	router, err := team.NewRouter("triage", map[string]*agent.Agent{"triage": triage, "specialist": specialist})
	if err != nil {
		return err
	}
	first, err := router.Run(ctx, "how should I build agents?")
	if err != nil {
		return err
	}
	second, err := router.Invoke(ctx, first.Thread, agent.Prompt("focus on durable execution"))
	if err != nil {
		return err
	}
	if second.Message != nil {
		for _, b := range second.Message.Content {
			fmt.Fprintf(out, "swarm: %s\n", b.Text)
		}
	}
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
