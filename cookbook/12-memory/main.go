// Memory: the engine's built-in memory tools let the agent persist and
// recall facts across runs.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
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
			fake.Step{Message: demo.Call("m1", "memory_write", `{"content":"用户喜欢乌龙茶","kind":"project"}`)},
			fake.Step{Message: demo.Call("m2", "memory_search", `{"query":"乌龙"}`)},
			fake.Step{Message: demo.Text("记住并找回了偏好")}),
		Coding: true})
	if err != nil {
		return err
	}
	defer cli.Close()
	def := agent.Definition{Name: "memo", Instructions: "Use the memory tools.",
		Tools:  []string{"memory_write", "memory_search"},
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	v, err := cli.Run(ctx, def, "记住我喜欢乌龙茶然后找回来")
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
