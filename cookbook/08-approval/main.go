// Approval flow: a write tool triggers waiting(approval); the user
// approves or denies through Decide.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/engine"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/local"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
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

func run(ctx context.Context, live bool, in io.Reader, out io.Writer) error {
	ws, err := os.MkdirTemp("", "t308-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)

	cli, err := local.Open(ctx, local.Config{
		Workspace: ws, NoMCP: true, NoHooks: true,
		Model: demo.Model(live,
			fake.CallID("w1", "write_note", map[string]string{"path": "note.txt", "text": "remember the milk"}),
			fake.Reply("Wrote note.txt.")),
		Tools: []tool.Tool{writeNote}})
	if err != nil {
		return err
	}
	defer cli.Close()

	// suggest mode: workspace_write needs approval.
	def := agent.Definition{
		Name: "demo", Instructions: "Write notes when asked.",
		Tools:  []string{"write_note"},
		Policy: policy.Config{Mode: policy.ModeSuggest}}
	ref, err := cli.Start(ctx, def, "Write note.txt", "")
	if err != nil {
		return err
	}

	v, err := cli.Wait(ctx, ref.RunID)
	if err != nil {
		return err
	}
	if v.Record.Status != store.RunWaiting || len(v.Pending) == 0 {
		fmt.Fprintln(out, "no approval needed:", v.Record.Status)
		return nil
	}
	r := bufio.NewReader(in)
	for _, ap := range v.Pending {
		fmt.Fprintf(out, "Approve %s? [y/N] ", ap.CallID)
		line, _ := r.ReadString('\n')
		ok := strings.HasPrefix(strings.ToLower(strings.TrimSpace(line)), "y")
		if err := cli.Decide(ctx, engine.Decision{
			CallID: ap.CallID, Approve: ok, Actor: "cookbook"}); err != nil {
			fmt.Fprintln(out, "decide:", err)
		}
	}
	v, err = cli.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "[%s] %s\n", v.Record.Status, v.Record.Result)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider (needs API key env)")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
