// Minimal agent: submit a run, stream events, print the result.
// Fake model by default; -live uses a real provider when a key exists.
package main

import (
	"context"
	"flag"
	"fmt"
	"path/filepath"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
)

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	ws, _ := filepath.Abs(".")
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Coding: true,
		Model: demo.Model(*live, fake.Step{Message: demo.Text("你好！我是 fake model（加 -live 和 API key 可用真实模型）")})})
	if err != nil {
		panic(err)
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "demo", Instructions: "You are a helpful assistant. Be brief.",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, err := cli.Start(context.Background(), def, "简单打个招呼", "")
	if err != nil {
		panic(err)
	}
	v, err := cli.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		panic(err)
	}
	fmt.Printf("[%s] %s\n", v.Record.Status, v.Record.Result)
}
