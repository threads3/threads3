// Custom tool: register a dice-rolling tool, let the fake model call it.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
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
	"github.com/threads3/framework/tool"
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

func pickModel(live bool) model.Model {
	if live && os.Getenv("ANTHROPIC_API_KEY") != "" {
		return anthropic.New(anthropic.Config{
			APIKey: os.Getenv("ANTHROPIC_API_KEY"), Model: "claude-sonnet-4-5"})
	}
	if live && os.Getenv("OPENAI_API_KEY") != "" {
		return openai.New(openai.Config{
			APIKey: os.Getenv("OPENAI_API_KEY"), Model: "gpt-5"})
	}
	// Scripted: the model "decides" to call dice, then answers.
	return fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{
			ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{
				Type: schema.BlockToolUse, ToolCallID: "d1", ToolName: "dice",
				Input: json.RawMessage(`{"n":2,"s":6}`)}}}},
		{Message: &schema.Message{
			ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText,
				Text: "骰子已掷，结果见上"}}}},
	}})
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	ws, _ := filepath.Abs(".")
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: pickModel(*live), Tools: []tool.Tool{dice}})
	if err != nil {
		panic(err)
	}
	defer cli.Close()

	def := agent.Definition{
		Name: "gamer", Instructions: "Use the dice tool when asked to roll.",
		Tools:  []string{"dice"},
		Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, err := cli.Start(context.Background(), def, "帮我掷一下 2d6", "")
	if err != nil {
		panic(err)
	}
	v, err := cli.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		panic(err)
	}
	for _, c := range v.Calls {
		out := ""
		if c.Result != nil {
			out = c.Result.Content[0].Text
		}
		fmt.Printf("call %s (%s): %s\n", c.CallID, c.Status, out)
	}
	fmt.Printf("[%s] %s\n", v.Record.Status, v.Record.Result)
}
