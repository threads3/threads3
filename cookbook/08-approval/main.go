// Approval flow: a write tool triggers waiting(approval); the user
// approves or denies through Decide.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/anthropic"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/model/openai"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

var writeNote = tool.Func(tool.Spec{
	Name: "write_note", Version: "1", Effect: tool.EffectWorkspaceWrite,
	Description: "Write a note file in the workspace.",
	InputSchema: json.RawMessage(`{
		"type":"object",
		"properties":{"path":{"type":"string"},"text":{"type":"string"}},
		"required":["path","text"],
		"additionalProperties":false
	}`),
}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		Path, Text string
	}
	json.Unmarshal(c.Input, &a)
	p := filepath.Join(c.Workdir, a.Path)
	if err := os.WriteFile(p, []byte(a.Text), 0o644); err != nil {
		return tool.TextResult(err.Error(), true), nil
	}
	return tool.TextResult("wrote "+a.Path, false), nil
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
	return fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{
			ID: "m1", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{
				Type: schema.BlockToolUse, ToolCallID: "w1", ToolName: "write_note",
				Input: json.RawMessage(`{"path":"note.txt","text":"hello from threads3"}`)}}}},
		{Message: &schema.Message{
			ID: "m2", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
			Content: []schema.Block{{Type: schema.BlockText,
				Text: "文件已写好"}}}},
	}})
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	ws, _ := filepath.Abs(".")
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: ws, Model: pickModel(*live), Tools: []tool.Tool{writeNote}})
	if err != nil {
		panic(err)
	}
	defer cli.Close()

	// suggest mode: workspace_write needs approval.
	def := agent.Definition{
		Name: "demo", Instructions: "Write notes when asked.",
		Tools:  []string{"write_note"},
		Policy: policy.Config{Mode: policy.ModeSuggest}}
	ref, err := cli.Start(context.Background(), def, "写一下 note.txt", "")
	if err != nil {
		panic(err)
	}

	v, err := cli.Wait(context.Background(), ref.RunID)
	if err != nil {
		panic(err)
	}
	if v.Record.Status != store.RunWaiting || len(v.Pending) == 0 {
		fmt.Println("no approval needed:", v.Record.Status)
		return
	}
	r := bufio.NewReader(os.Stdin)
	for _, ap := range v.Pending {
		fmt.Printf("Approve %s? [y/N] ", ap.CallID)
		line, _ := r.ReadString('\n')
		ok := strings.HasPrefix(strings.ToLower(strings.TrimSpace(line)), "y")
		if err := cli.Decide(context.Background(), runtime.Decision{
			CallID: ap.CallID, Approve: ok, Actor: "cookbook"}); err != nil {
			fmt.Println("decide:", err)
		}
	}
	v, err = cli.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		panic(err)
	}
	fmt.Printf("[%s] %s\n", v.Record.Status, v.Record.Result)
}
