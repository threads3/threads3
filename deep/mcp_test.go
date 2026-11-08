package deep_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/internal/mcptest"
	"github.com/threads3/framework/mcp"
)

func TestMCPServersOfferTools(t *testing.T) {
	hs := httptest.NewServer((&mcptest.Server{Era: mcptest.Modern}).Handler())
	t.Cleanup(hs.Close)
	m := fake.New(fake.Config{Steps: []fake.Step{text("ok")}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithMCPServers(mcp.ServerConfig{Name: "docs", URL: hs.URL}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	if _, err := a.Invoke(ctx, "t", agentkit.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, d := range m.Requests()[0].Tools {
		names = append(names, d.Name)
	}
	if !strings.Contains(strings.Join(names, ","), "docs") {
		t.Fatalf("no MCP tools offered: %v", names)
	}
}
