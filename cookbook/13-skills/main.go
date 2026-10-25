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

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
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
	skill := "---\nname: greeter\ndescription: 用固定格式打招呼\n---\n\n总是回答：你好，<名字>！\n"
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(skill), 0644); err != nil {
		return err
	}
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws,
		Model: demo.Model(live,
			fake.Step{Message: demo.Call("s1", "skill", `{"name":"greeter"}`)},
			fake.Step{Message: demo.Text("你好，世界！")}),
		Coding: true})
	if err != nil {
		return err
	}
	defer cli.Close()
	def := agent.Definition{Name: "sk", Instructions: "Load the greeter skill before greeting.",
		Tools: []string{"skill"}, Policy: policy.Config{Mode: policy.ModeFullAuto}}
	v, err := cli.Run(ctx, def, "和世界打招呼")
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
