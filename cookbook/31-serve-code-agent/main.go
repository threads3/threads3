// Serve a code agent: a deep agent built in Go (here with its own Go
// tool) behind the HTTP API in one call; a client runs it by name and
// gets the engine's runs, events and approvals (design 24).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/client"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/serve"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t331-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	weather := tool.Func(tool.Spec{Name: "weather", Version: "1", Effect: tool.EffectReadOnly, Description: "Current weather of a city",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("Oslo: 4°C, light rain", false), nil
		})
	m := demo.Model(live,
		fake.Step{Message: demo.Call("w1", "weather", `{"city":"Oslo"}`)},
		fake.Step{Message: demo.Text("It is 4°C with light rain in Oslo.")})

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	ready := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- serve.Run(ctx, "127.0.0.1:0", serve.Config{
			Workspace: ws, Model: m, Token: "t",
			Agents: map[string]deep.EngineAgent{"forecaster": {Options: []deep.Option{deep.WithTools(weather),
				deep.WithSystemPrompt("Answer weather questions with the weather tool.")}}},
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
