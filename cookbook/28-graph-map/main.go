// Graph map: one map node fans a child graph out over an array with
// bounded concurrency and ordered results.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	worker := graph.New("worker", "1").State("v", "").State("item", "").
		Compute("upper", "upper", "v").StartFrom("upper").OutputKey("v").Build()
	items, _ := json.Marshal([]string{"alpha", "beta", "gamma"})
	main := graph.New("mapdemo", "1").
		State("items", "").State("results", "").
		InitStateValue("items", items).
		Map("each", "items", "worker", "item", "", 2, 0, "results").
		StartFrom("each").OutputKey("results").Build()

	ws, err := os.MkdirTemp("", "t328-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws, Model: demo.Model(live), Engine: runtime.Config{Graphs: map[string]graph.Graph{"mapdemo": main, "worker": worker}, Funcs: map[string]graph.Func{
			"upper": func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
				var s string
				_ = json.Unmarshal(in["item"], &s)
				return json.Marshal(strings.ToUpper(s))
			},
		}}})
	if err != nil {
		return err
	}
	defer cli.Close()
	def := agent.Definition{Name: "m", Instructions: "map", Graph: "mapdemo",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	v, err := cli.Run(ctx, def, "run map")
	if err != nil {
		return err
	}
	var results []string
	if v.Graph != nil {
		_ = json.Unmarshal(v.Graph.State["results"], &results)
	}
	fmt.Fprintf(out, "results: %s\n", strings.Join(results, ", "))
	fmt.Fprintf(out, "[%s]\n", v.Record.Status)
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
