// Serve a code agent: a deep agent built in Go (here with its own Go
// tool) behind the HTTP API in one call; a client runs it by name and
// gets the engine's runs, events and approvals (design 24).
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/client"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/runtime"
	"github.com/threads3/threads3/serve"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t331-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	type weatherIn struct {
		City string `json:"city" desc:"City name"`
	}
	weather := tool.ReadOnly("weather", "Current weather of a city",
		func(_ context.Context, in weatherIn) (string, error) {
			return in.City + ": 4°C, light rain", nil
		})
	m := demo.Model(live,
		fake.Call("weather", weatherIn{City: "Oslo"}),
		fake.Reply("It is 4°C with light rain in Oslo."))

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	ready := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- serve.Run(ctx, "127.0.0.1:0", serve.Config{
			Workspace: ws, Model: m, Token: "t",
			Agents: map[string]deep.EngineAgent{
				"forecaster": serve.Agent(
					deep.WithTools(weather),
					deep.WithSystemPrompt("Answer weather questions with the weather tool."),
				),
			},
			Policy: policy.Config{Mode: policy.ModeFullAuto},
			Local: func(c *local.Config) {
				c.NoMCP, c.NoHooks, c.NoSkills, c.NoMemory, c.NoInstructions = true, true, true, true, true
			},
		}, func(addr string) { ready <- addr })
	}()
	var addr string
	select {
	case addr = <-ready:
	case err := <-errCh:
		return err
	}
	fmt.Fprintf(out, "serving forecaster on %s\n", addr)

	c := client.New("http://"+addr, "t")
	ref, err := c.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "forecaster"},
		Input: runtime.TextInput("What's the weather in Oslo?")})
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	v, err := c.Get(wctx, ref.RunID)
	for err == nil && !store.TerminalRun(v.Record.Status) {
		time.Sleep(50 * time.Millisecond)
		v, err = c.Get(wctx, ref.RunID)
	}
	if err != nil {
		return err
	}
	for _, call := range v.Calls {
		fmt.Fprintf(out, "tool %s ran\n", call.Name)
	}
	fmt.Fprintf(out, "[%s] %s\n", v.Record.Status, v.Record.Result)
	stop()
	return <-errCh
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
