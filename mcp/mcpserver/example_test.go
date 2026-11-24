package mcpserver_test

import (
	"context"
	"fmt"
	"net/http/httptest"

	"github.com/threads3/threads3/mcp"
	"github.com/threads3/threads3/mcp/mcpserver"
	"github.com/threads3/threads3/tool"
)

func ExampleNew() {
	type in struct {
		Name string `json:"name" desc:"Name to greet"`
	}
	greet := tool.ReadOnly("greet", "Greet someone", func(_ context.Context, x in) (string, error) {
		return "hello " + x.Name, nil
	})
	srv := mcpserver.New(mcpserver.Config{Name: "demo", Version: "1.0.0"}, greet)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	client, _ := mcp.Connect(context.Background(), mcp.ServerConfig{Name: "demo", URL: ts.URL}, mcp.Options{})
	defer client.Close()
	res, _ := client.CallTool(context.Background(), "greet", map[string]any{"name": "world"})
	fmt.Println(res.Content[0].Text)
	// Output:
	// hello world
}
