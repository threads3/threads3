// Minimal agent: submit a run, stream events, print the result.
// Fake model by default; -live uses a real provider when a key exists.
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
	ws, err := os.MkdirTemp("", "t301-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)

	cli, err := local.Open(ctx, local.Config{
		Workspace: ws, Coding: true, NoMCP: true, NoHooks: true,
		Model: demo.Model(live, fake.Reply("Hello! I am the fake model (use -live and an API key for a real one)."))})
	if err != nil {
		return err
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "demo", Instructions: "You are a helpful assistant. Be brief.",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, err := cli.Start(ctx, def, "Say hello", "")
	if err != nil {
		return err
	}
	v, err := cli.WaitTerminal(ctx, ref.RunID)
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
