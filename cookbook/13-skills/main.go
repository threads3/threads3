// Skills: a SKILL.md in .threads3/skills is loaded on demand via the
// runtime `skill` tool — progressive disclosure.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t3cb13-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	skillDir := filepath.Join(ws, ".threads3", "skills", "greeter")
	if err := os.MkdirAll(skillDir, 0755); err != nil {
		return err
	}
	skill := "---\nname: greeter\ndescription: Greets in a fixed format\n---\n\nAlways answer: Hello, <name>!\n"
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(skill), 0644); err != nil {
		return err
	}
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws,
		Model: demo.Model(live,
			fake.Step{Message: demo.Call("s1", "skill", `{"name":"greeter"}`)},
			fake.Step{Message: demo.Text("Hello, world!")}),
		Coding: true})
	if err != nil {
		return err
	}
	defer cli.Close()
	def := agent.Definition{Name: "sk", Instructions: "Load the greeter skill before greeting.",
		Tools: []string{"skill"}, Policy: policy.Config{Mode: policy.ModeFullAuto}}
	v, err := cli.Run(ctx, def, "Greet the world")
	if err != nil {
		return err
	}
	for _, c := range v.Calls {
		if c.Result != nil {
			fmt.Fprintf(out, "%s → loaded\n", c.Name)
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
