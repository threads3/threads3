// Streaming: submit a run and watch its events as they happen.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

var dice = tool.Func(tool.Spec{
	Name: "dice", Version: "1", Description: "Roll a die.", Effect: tool.EffectReadOnly,
	InputSchema: []byte(`{"type":"object","properties":{},"additionalProperties":false}`),
}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
	return tool.TextResult("4", false), nil
})

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t302-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws, StateDir: "",
		Model: demo.Model(live,
			fake.Step{Message: demo.Call("d1", "dice", `{}`)},
			fake.Step{Message: demo.Text("You rolled a 4.")}),
		Tools: []tool.Tool{dice}, Coding: true})
	if err != nil {
		return err
	}
	defer cli.Close()
	def := agent.Definition{Name: "roller", Instructions: "Use dice when asked.",
		Tools: []string{"dice"}, Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, err := cli.Start(ctx, def, "Roll a die", "")
	if err != nil {
		return err
	}
	err = cli.Watch(ctx, ref.RunID, func(ev schema.Event) error {
		switch ev.Type {
		case schema.EventToolProposed:
			fmt.Fprintf(out, "→ tool.proposed\n")
		case schema.EventToolCompleted:
			fmt.Fprintf(out, "→ tool.completed\n")
		case schema.EventMessageDelta:
			fmt.Fprintf(out, "→ message.delta\n")
		case schema.EventRunFinished:
			fmt.Fprintf(out, "→ run.finished\n")
		default:
			fmt.Fprintf(out, "→ %s\n", ev.Type)
		}
		return nil
	})
	if err != nil {
		return err
	}
	v, err := cli.Get(ctx, ref.RunID)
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
