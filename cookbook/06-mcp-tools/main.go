// MCP tools: connect a Streamable-HTTP MCP server in-process and let the
// agent call its tools through the mcptool adapter.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/cookbook/internal/demo"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/internal/mcptest"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/mcp"
	"github.com/threads3/framework/mcp/mcptool"
	"github.com/threads3/framework/policy"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	// An in-process MCP server advertising one tool.
	fakeSrv := &mcptest.Server{
		Era: mcptest.Modern,
		Tools: []mcptest.Tool{{
			Name: "echo", Description: "echoes args",
			InputSchema: map[string]any{"type": "object",
				"properties": map[string]any{"text": map[string]any{"type": "string"}},
				"required":   []string{"text"}},
		}},
		Call: func(name string, args map[string]any) any {
			return map[string]any{"echo": args["text"]}
		},
	}
	hs := httptest.NewServer(fakeSrv.Handler())
	defer hs.Close()
	srv, err := mcp.Connect(ctx,
		mcp.ServerConfig{Name: "demo-mcp", URL: hs.URL},
		mcp.Options{ProbeTimeout: 3 * time.Second})
	if err != nil {
		return err
	}
	defer srv.Close()
	tools := mcptool.FromServer(srv)
	fmt.Fprintf(out, "MCP tools: ")
	for _, t := range tools {
		fmt.Fprintf(out, "%s ", t.Spec().Name)
	}
	fmt.Fprintln(out)

	ws, err := os.MkdirTemp("", "t306-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(ws)
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws,
		Model: demo.Model(live,
			fake.Step{Message: demo.Call("e1", tools[0].Spec().Name, `{"text":"hello mcp"}`)},
			fake.Step{Message: demo.Text("MCP 回显完成")}),
		Tools: tools, Coding: true})
	if err != nil {
		return err
	}
	defer cli.Close()
	def := agent.Definition{Name: "mcpdemo", Instructions: "Use the MCP tool.",
		Tools: []string{tools[0].Spec().Name}, Policy: policy.Config{Mode: policy.ModeFullAuto}}
	v, err := cli.Run(ctx, def, "call echo")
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
