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
	"io"
	"os"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/graph"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/runtime"
	"github.com/threads3/threads3/store"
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

func branchGraph(name, fn string) graph.Graph {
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
		"branch-a": branchGraph("branch-a", "scan-a"),
		"branch-b": branchGraph("branch-b", "scan-b"),
	}
}

func run(ctx context.Context, in io.Reader, out io.Writer, delayA, delayB time.Duration) error {
	ws, err := os.MkdirTemp("", "t327-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)

	cli, err := local.Open(ctx, local.Config{
		Workspace: ws, NoMCP: true, NoHooks: true,
		Model: demo.Model(false), Engine: runtime.Config{Graphs: buildGraphs(), Funcs: map[string]graph.Func{
			"scan-a": findingsFunc("A", delayA),
			"scan-b": findingsFunc("B", delayB),
		}},
	})
	if err != nil {
		return err
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "loop", Instructions: "workflow", Graph: "loop",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, err := cli.Start(ctx, def, "collect findings", "")
	if err != nil {
		return err
	}

	// Wait for the interrupt to park the run.
	for {
		got, err := cli.Wait(ctx, ref.RunID)
		if err != nil {
			return err
		}
		if got.Record.Status == store.RunWaiting &&
			got.Record.WaitReason == store.WaitInput {
			if got.Graph != nil {
				fmt.Fprintf(out, "findings: %s\n", got.Graph.State["findings"])
			}
			break
		}
		if store.TerminalRun(got.Record.Status) {
			fmt.Fprintf(out, "[%s] %s\n", got.Record.Status, got.Record.Result)
			return nil
		}
	}
	fmt.Fprint(out, "confirm? type your answer: ")
	line, _ := bufio.NewReader(in).ReadString('\n')
	line = strings.TrimSpace(line)
	answer, _ := json.Marshal(line)

	if err := cli.ProvideInput(ctx, ref.RunID, "confirm", answer); err != nil {
		return err
	}
	got, err := cli.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "[%s] %s\n", got.Record.Status, got.Record.Result)
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdin, os.Stdout, 200*time.Millisecond, 400*time.Millisecond); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
