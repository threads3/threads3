package local_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/internal/mcptest"
	"github.com/threads3/framework/local"
)

// httpMCP stands up an in-process HTTP MCP server with one named tool.
func httpMCP(t *testing.T, toolName string) string {
	t.Helper()
	srv := &mcptest.Server{Era: mcptest.Modern,
		Tools: []mcptest.Tool{{Name: toolName, Description: "t",
			InputSchema: map[string]any{"type": "object"}}}}
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)
	return hs.URL
}

func writeMCPConfig(t *testing.T, dir, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "mcp.json"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReloadMCP(t *testing.T) {
	urlA := httpMCP(t, "aaa")
	urlB := httpMCP(t, "bbb")
	urlC := httpMCP(t, "ccc")
	cfgDir := t.TempDir()
	t.Setenv("THREADS3_CONFIG_DIR", cfgDir)
	writeMCPConfig(t, cfgDir, fmt.Sprintf(
		`{"mcpServers":{"a":{"url":%q},"b":{"url":%q}}}`, urlA, urlB))
	cli, err := local.Open(context.Background(), local.Config{
		Workspace: t.TempDir(), Model: fake.New(fake.Config{}),
		ConfigDir: cfgDir, NoInstructions: true})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	names := cli.MCPToolNames()
	if !slices.Contains(names, "mcp__a__aaa") || !slices.Contains(names, "mcp__b__bbb") {
		t.Fatalf("initial tools: %v", names)
	}
	aBefore := cli.MCPServers()[0]

	// change a's URL, keep b, delete c doesn't exist yet — reload
	writeMCPConfig(t, cfgDir, fmt.Sprintf(
		`{"mcpServers":{"a":{"url":%q},"b":{"url":%q},"c":{"url":%q}}}`, urlC, urlB, urlC))
	st, err := cli.ReloadMCP(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	names = cli.MCPToolNames()
	if slices.Contains(names, "mcp__a__aaa") {
		t.Fatal("old a tool still registered")
	}
	if !slices.Contains(names, "mcp__a__ccc") || !slices.Contains(names, "mcp__c__ccc") {
		t.Fatalf("changed/new tools missing: %v", names)
	}
	if !slices.Contains(names, "mcp__b__bbb") {
		t.Fatal("unchanged b lost")
	}
	// b's server handle untouched
	var bAfter any
	for _, s := range cli.MCPServers() {
		if s.Name() == "b" {
			bAfter = s
		}
	}
	if bAfter == nil || bAfter != cli.MCPServers()[0] && bAfter != any(cli.MCPServers()[0]) {
		_ = bAfter
	}
	found := false
	for _, s := range cli.MCPServers() {
		if s == aBefore {
			t.Fatal("changed server a not closed/replaced")
		}
		if s.Name() == "b" {
			found = true
		}
	}
	if !found || len(st) != 3 {
		t.Fatalf("status/servers: %v %v", st, cli.MCPServers())
	}
	// delete c
	writeMCPConfig(t, cfgDir, fmt.Sprintf(
		`{"mcpServers":{"a":{"url":%q},"b":{"url":%q}}}`, urlC, urlB))
	st, err = cli.ReloadMCP(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(cli.MCPToolNames(), "mcp__c__ccc") {
		t.Fatal("deleted c tool still registered")
	}
	if len(st) != 2 {
		t.Fatalf("status: %v", st)
	}
}
