// Typed tool: define a tool once as a Go function — the input schema and
// the call decoding come from the parameter struct.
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
	"github.com/threads3/threads3/tool"
)

// weatherIn is the tool's input contract — the JSON schema is derived from
// it (desc/enum tags, omitempty/pointer → optional, nested structs).
type weatherIn struct {
	City    string `json:"city" desc:"City name"`
	Days    int    `json:"days" desc:"Forecast days"`
	Units   units  `json:"units"`
	Verbose *bool  `json:"verbose,omitempty"`
}

type units struct {
	Temp string `json:"temp" enum:"c,f" desc:"Temperature unit"`
	Wind string `json:"wind,omitempty"`
}

var weather = tool.Typed(tool.Spec{
	Name: "weather", Version: "1", Description: "Weather forecast", Effect: tool.EffectReadOnly,
}, func(ctx context.Context, c tool.Call, in weatherIn) (tool.Result, error) {
	return tool.TextResult(fmt.Sprintf("%s: %d-day forecast (%s)", in.City, in.Days, in.Units.Temp), false), nil
})

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t303-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws,
		Model: demo.Model(live,
			fake.Step{Message: demo.Call("w1", "weather", `{"city":"Shanghai","days":3,"units":{"temp":"c"}}`)},
			fake.Step{Message: demo.Text("Here is the Shanghai forecast.")}),
		Tools: []tool.Tool{weather}, Coding: true})
	if err != nil {
		return err
	}
	defer cli.Close()
	def := agent.Definition{Name: "wx", Instructions: "Use weather when asked about the forecast.",
		Tools: []string{"weather"}, Policy: policy.Config{Mode: policy.ModeFullAuto}}
	v, err := cli.Run(ctx, def, "Shanghai weather for the next 3 days?")
	if err != nil {
		return err
	}
	for _, c := range v.Calls {
		if c.Result != nil {
			fmt.Fprintf(out, "%s(%s) → %s\n", c.Name, string(c.Input), c.Result.Content[0].Text)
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
