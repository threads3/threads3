// Memory: the engine's built-in memory tools let the agent persist and
// recall facts across runs.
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
)

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t312-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws,
		Model: demo.Model(live,
			fake.Step{Message: demo.Call("m1", "memory_write", `{"content":"The user likes oolong tea","kind":"project"}`)},
			fake.Step{Message: demo.Call("m2", "memory_search", `{"query":"oolong"}`)},
			fake.Step{Message: demo.Text("Remembered the preference and found it again.")}),
		Coding: true})
	if err != nil {
		return err
	}
	defer cli.Close()
	def := agent.Definition{Name: "memo", Instructions: "Use the memory tools.",
		Tools:  []string{"memory_write", "memory_search"},
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	v, err := cli.Run(ctx, def, "Remember that I like oolong tea, then look it up")
	if err != nil {
		return err
	}
	for _, c := range v.Calls {
		if c.Result != nil {
			fmt.Fprintf(out, "%s → %s\n", c.Name, c.Result.Content[0].Text)
		}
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
