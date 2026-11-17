// Sub-agents: the parent delegates work to a named child via the `task`
// tool; the child runs as its own durable run.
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
	"github.com/threads3/framework/runtime"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	researcher := agent.Definition{
		Name: "researcher", Instructions: "Answer with one short fact.",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	// Scripted both agents: the model first delegates, then summarizes.
	// The child's own model call is its next step.
	ws, err := os.MkdirTemp("", "t305-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws,
		Model: demo.Model(live,
			fake.Step{Message: demo.Call("t1", "task", `{"description":"research memory layout","prompt":"一句话说明 threads3 的 store","agent":"researcher"}`)},
			fake.Step{Message: demo.Text("孩子回答：store 是后端无关的存储")},
			fake.Step{Message: demo.Text("研究结论已收集")}),
		Coding: true, Engine: runtime.Config{SubAgents: map[string]agent.Definition{"researcher": researcher}},
	})
	if err != nil {
		return err
	}
	defer cli.Close()
	parent := agent.Definition{
		Name: "lead", Instructions: "Delegate research via task.",
		Tools: []string{"task"}, SubAgents: []agent.SubAgent{{Name: "researcher"}},
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	v, err := cli.Run(ctx, parent, "调研一下 store")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "parent %s [%s] %s\n", v.Record.ID, v.Record.Status, v.Record.Result)
	for _, ch := range v.Children {
		cv, err := cli.Get(ctx, ch.RunID)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "  └─ child %s (%s) [%s] %s\n", cv.Record.ID, ch.AgentName, cv.Record.Status, cv.Record.Result)
	}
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
