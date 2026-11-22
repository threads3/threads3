// Custom tool: register a dice-rolling tool, let the fake model call it.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/tool"
)

// dice is a custom tool: rolls NdS dice.
var dice = tool.Func(tool.Spec{
	Name:        "dice",
	Version:     "1",
	Description: "Roll N dice with S sides, e.g. 2d6.",
	Effect:      tool.EffectReadOnly,
	InputSchema: json.RawMessage(`{
		"type":"object",
		"properties":{"n":{"type":"integer"},"s":{"type":"integer"}},
		"required":["n","s"],
		"additionalProperties":false
	}`),
}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		N int `json:"n"`
		S int `json:"s"`
	}
	if err := json.Unmarshal(c.Input, &a); err != nil || a.N < 1 || a.S < 2 {
		return tool.TextResult("bad args: need n>=1, s>=2", true), nil
	}
	total := 0
	for i := 0; i < a.N; i++ {
		total += 1 + rand.IntN(a.S)
	}
	return tool.TextResult(fmt.Sprintf("rolled %dd%d = %d", a.N, a.S, total), false), nil
})

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t304-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)

	cli, err := local.Open(ctx, local.Config{
		Workspace: ws, NoMCP: true, NoHooks: true,
		Model: demo.Model(live,
			fake.CallID("d1", "dice", map[string]int{"n": 2, "s": 6}),
			fake.Reply("Rolled the dice: see the result above.")),
		Tools: []tool.Tool{dice}})
	if err != nil {
		return err
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "gamer", Instructions: "Use the dice tool when asked to roll.",
		Tools:  []string{"dice"},
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, err := cli.Start(ctx, def, "Roll 2d6 for me", "")
	if err != nil {
		return err
	}
	v, err := cli.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		return err
	}
	for _, c := range v.Calls {
		text := ""
		if c.Result != nil && len(c.Result.Content) > 0 {
			text = c.Result.Content[0].Text
		}
		fmt.Fprintf(out, "call %s (%s): %s\n", c.CallID, c.Status, text)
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
