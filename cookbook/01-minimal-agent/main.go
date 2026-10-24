// Minimal agent: submit a run, stream events, print the result.
// Fake model by default; -live uses a real provider when a key exists.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/anthropic"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/model/openai"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
)

func pickModel(live bool) model.Model {
	if live && os.Getenv("ANTHROPIC_API_KEY") != "" {
		return anthropic.New(anthropic.Config{
			APIKey: os.Getenv("ANTHROPIC_API_KEY"), Model: "claude-sonnet-4-5"})
	}
	if live && os.Getenv("OPENAI_API_KEY") != "" {
		return openai.New(openai.Config{
			APIKey: os.Getenv("OPENAI_API_KEY"), Model: "gpt-5"})
	}
	// Scripted fallback: one assistant text message.
	return fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{
			ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText,
				Text: "你好！我是 fake model（加 -live 和 API key 可用真实模型）"}}},
		}}})
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	ws, _ := filepath.Abs(".")
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: pickModel(*live), Coding: true})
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
