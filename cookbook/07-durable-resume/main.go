// Durable resume: a run whose tool blocks is killed mid-execution when the
// engine closes; reopening on the same store finishes it — crash recovery.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/tool"
)

var slowTool = tool.Func(tool.Spec{
	Name: "slow", Version: "1", Description: "Sleeps 2s then answers.", Effect: tool.EffectReadOnly,
	InputSchema: []byte(`{"type":"object","properties":{},"additionalProperties":false}`),
}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
	select {
	case <-time.After(2 * time.Second):
		return tool.TextResult("slow answer", false), nil
	case <-ctx.Done():
		return tool.Result{}, ctx.Err()
	}
})

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t3cb07-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	state := filepath.Join(ws, ".threads3")
	def := agent.Definition{Name: "w", Instructions: "Call slow once.",
		Tools: []string{"slow"}, Policy: policy.Config{Mode: policy.ModeFullAuto}}

	// Engine 1: start the run, close mid-tool.
	cli1, err := local.Open(ctx, local.Config{
		Workspace: ws, StateDir: state,
		Model: demo.Model(live, fake.Step{Message: demo.Call("s1", "slow", `{}`)}),
		Tools: []tool.Tool{slowTool}, Coding: true})
	if err != nil {
		return err
	}
	ref, err := cli1.Start(ctx, def, "go", "")
	if err != nil {
		cli1.Close()
		return err
	}
	time.Sleep(400 * time.Millisecond) // inside the tool's 2s sleep
	fmt.Fprintln(out, "engine 1 closing mid-tool…")
	cli1.Close()

	// Engine 2: same store — recovery re-dispatches the call, the run
	// finishes with the next scripted step.
	cli2, err := local.Open(ctx, local.Config{
		Workspace: ws, StateDir: state,
		Model: demo.Model(live, fake.Step{Message: demo.Text("Recovered and finished.")}),
		Tools: []tool.Tool{slowTool}, Coding: true})
	if err != nil {
		return err
	}
	defer cli2.Close()
	v, err := cli2.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "[%s] %s\n", v.Record.Status, v.Record.Result)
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
