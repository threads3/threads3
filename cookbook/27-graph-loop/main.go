// Graph loop: two parallel branches each append findings into one
// shared state key (reducer=append), then an interrupt node parks the
// run in waiting(input) until a human confirms. Run it and type an
// answer when prompted — kill the process mid-wait and re-run to see
// the interrupt survive a crash.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/store"
)

func findingsFunc(tag string, delay time.Duration) graph.Func {
	return func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		select {
		case <-time.After(delay):
			return json.Marshal("finding-" + tag)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func branchGraph(name, fn string, delay time.Duration) graph.Graph {
	return graph.New(name, "1").State("findings", "").
		Compute("scan", fn, "findings").
		StartFrom("scan").OutputKey("findings").Build()
}

func buildGraphs() map[string]graph.Graph {
	main := graph.New("loop", "1").
		State("findings", graph.ReducerAppend).
		State("answer", "").
		Parallel("scan", []string{"branch-a", "branch-b"}, "",
			graph.Edge{To: "confirm"}).
		Interrupt("confirm", "answer").
		StartFrom("scan").OutputKey("answer").Build()
	n := main.Nodes["confirm"]
	n.Prompt = "Review the collected findings and confirm to finish"
	main.Nodes["confirm"] = n
	return map[string]graph.Graph{
		"loop":     main,
		"branch-a": branchGraph("branch-a", "scan-a", 200*time.Millisecond),
		"branch-b": branchGraph("branch-b", "scan-b", 400*time.Millisecond),
	}
}

func main() {
	ws := filepath.Join(os.TempDir(), "t3-cookbook-27")
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: fake.New(fake.Config{}),
		Graphs: buildGraphs(),
		Funcs: map[string]graph.Func{
			"scan-a": findingsFunc("A", 200*time.Millisecond),
			"scan-b": findingsFunc("B", 400*time.Millisecond),
		},
	})
	if err != nil {
		panic(err)
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "loop", Instructions: "workflow", Graph: "loop",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, err := cli.Start(context.Background(), def, "collect findings", "")
	if err != nil {
		panic(err)
	}

	// Wait for the interrupt to park the run.
	for {
		got, err := cli.Wait(context.Background(), ref.RunID)
		if err != nil {
			panic(err)
		}
		if got.Record.Status == store.RunWaiting &&
			got.Record.WaitReason == store.WaitInput {
			if got.Graph != nil {
				fmt.Printf("findings: %s\n", got.Graph.State["findings"])
			}
			break
		}
		if store.TerminalRun(got.Record.Status) {
			fmt.Printf("[%s] %s\n", got.Record.Status, got.Record.Result)
			return
		}
	}
	fmt.Print("confirm? type your answer: ")
	line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
	line = strings.TrimSpace(line)
	answer, _ := json.Marshal(line)

	if err := cli.ProvideInput(context.Background(), ref.RunID, "confirm",
		answer); err != nil {
		panic(err)
	}
	got, err := cli.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		panic(err)
	}
	fmt.Printf("[%s] %s\n", got.Record.Status, got.Record.Result)
}
