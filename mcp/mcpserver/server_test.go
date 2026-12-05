package mcpserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/mcp"
	"github.com/threads3/threads3/mcp/mcpserver"
	"github.com/threads3/threads3/tool"
)

func TestMCPServerHTTPInteropWithClientAndAgentTool(t *testing.T) {
	type addIn struct {
		A int `json:"a" desc:"first operand"`
		B int `json:"b" desc:"second operand"`
	}
	add := tool.ReadOnly("add", "Add two integers", func(_ context.Context, in addIn) (int, error) {
		return in.A + in.B, nil
	})
	helperAgent, err := agent.New(agent.Config{Model: fake.Script(fake.Reply("42 is the answer"))})
	if err != nil {
		t.Fatal(err)
	}
	askHelper := mcpserver.AgentTool("ask_helper", "Ask the helper agent", helperAgent)

	srv := mcpserver.New(mcpserver.Config{Name: "test-srv", Version: "1.0.0"}, add, askHelper)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Connect with threads3's own MCP client to verify full wire compatibility.
	ctx := context.Background()
	cli, err := mcp.Connect(ctx, mcp.ServerConfig{Name: "local", URL: ts.URL}, mcp.Options{ProbeTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("mcp.Connect: %v", err)
	}
	defer cli.Close()

	list := cli.ToolDefs()
	if len(list) != 2 {
		t.Fatalf("expected 2 tools, got %+v", list)
	}
	res, err := cli.CallTool(ctx, "add", map[string]any{"a": 19, "b": 23})
	if err != nil || res.IsError || len(res.Content) == 0 || res.Content[0].Text != "42" {
		t.Fatalf("add result: err=%v res=%+v", err, res)
	}
	res, err = cli.CallTool(ctx, "ask_helper", map[string]any{"prompt": "meaning of life"})
	if err != nil || res.IsError || res.Content[0].Text != "42 is the answer" {
		t.Fatalf("ask_helper result: err=%v res=%+v", err, res)
	}
}

func TestMCPServerStdioRoundTrip(t *testing.T) {
	ping := tool.NoArgs("ping", "Returns pong", func(context.Context) (string, error) { return "pong", nil })
	srv := mcpserver.New(mcpserver.Config{}, ping)

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ping","arguments":{}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 { // notification produces no response
		t.Fatalf("expected 3 responses, got %d:\n%s", len(lines), out.String())
	}
	var callResp struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[2]), &callResp); err != nil {
		t.Fatal(err)
	}
	if callResp.Result.IsError || len(callResp.Result.Content) == 0 || callResp.Result.Content[0].Text != "pong" {
		t.Fatalf("stdio call resp: %+v", callResp)
	}
}
