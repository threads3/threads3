// MCP Server: expose Go tools and agents over Streamable HTTP MCP using
// the Go standard library only, then connect with threads3's MCP client.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http/httptest"
	"os"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/mcp"
	"github.com/threads3/threads3/mcp/mcpserver"
	"github.com/threads3/threads3/tool"
)

func run(ctx context.Context, live bool, out io.Writer) error {
	type sumIn struct {
		A int `json:"a" desc:"First integer"`
		B int `json:"b" desc:"Second integer"`
	}
	add := tool.ReadOnly("add", "Add two integers", func(_ context.Context, in sumIn) (string, error) {
		return fmt.Sprintf("%d", in.A+in.B), nil
	})
	m := demo.Model(live, fake.Reply("Go 1.25 is ready."))
	a, err := agent.New(agent.Config{Name: "advisor", Model: m})
	if err != nil {
		return err
	}
	srv := mcpserver.New(mcpserver.Config{Name: "cookbook-mcp", Version: "1.0.0"},
		add,
		mcpserver.AgentTool("ask_advisor", "Ask the advisor agent", a),
	)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	client, err := mcp.Connect(ctx, mcp.ServerConfig{Name: "cookbook-mcp", URL: ts.URL}, mcp.Options{})
	if err != nil {
		return err
	}
	defer client.Close()

	res, err := client.CallTool(ctx, "add", map[string]any{"a": 20, "b": 22})
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "tools=%d add(20,22)=%s\n", len(client.ToolDefs()), res.Content[0].Text)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
