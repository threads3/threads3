package mcptool_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/threads3/mcp"
	"github.com/threads3/threads3/mcp/mcpserver"
	"github.com/threads3/threads3/mcp/mcptool"
	"github.com/threads3/threads3/tool"
)

func TestFromServerWrapsAndExecutesTools(t *testing.T) {
	type echoIn struct {
		Msg string `json:"msg" desc:"Message to echo"`
	}
	echoTool := tool.ReadOnly("echo", "Echo back a message", func(_ context.Context, in echoIn) (string, error) {
		return "echo:" + in.Msg, nil
	})
	srv := mcpserver.New(mcpserver.Config{
		Name:    "demo",
		Version: "1.0.0",
	}, echoTool)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	ctx := context.Background()
	client, err := mcp.Connect(ctx, mcp.ServerConfig{
		Name:          "demo",
		URL:           ts.URL,
		ReadOnlyTools: []string{"echo"},
	}, mcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	tools := mcptool.FromServer(client)
	if len(tools) != 1 {
		t.Fatalf("expected 1 adapted tool, got %d", len(tools))
	}
	spec := tools[0].Spec()
	if spec.Name != "mcp__demo__echo" || spec.Effect != tool.EffectReadOnly {
		t.Fatalf("unexpected spec: %+v", spec)
	}

	res, err := tools[0].Execute(ctx, tool.Call{Input: json.RawMessage(`{"msg":"hello"}`)})
	if err != nil || res.IsError || !strings.Contains(res.Content[0].Text, "echo:hello") {
		t.Fatalf("execute: %+v %v", res, err)
	}

	// Invalid JSON returns a structured tool error result instead of panicking.
	bad, err := tools[0].Execute(ctx, tool.Call{Input: json.RawMessage(`{invalid`)})
	if err != nil || !bad.IsError || !strings.Contains(bad.Content[0].Text, "invalid MCP arguments") {
		t.Fatalf("invalid json: %+v %v", bad, err)
	}
}
