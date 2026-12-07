package host_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/assets/agentmw"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/deep/host"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/internal/mcptest"
	"github.com/threads3/threads3/mcp"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/tool"
)

func TestDefinitionAssetDigestIsDefinitionDigest(t *testing.T) {
	def := agent.Definition{Name: "writer", Instructions: "write", Tools: []string{"b", "a"}}
	a := host.DefinitionAsset(def)
	if a.Kind != string(assets.KindAgent) || a.Name != "writer" {
		t.Fatalf("asset = %#v", a)
	}
	if got := assets.Digest(a.Data); got != def.Digest() {
		t.Fatalf("asset digest %s, definition digest %s", got, def.Digest())
	}
}

func TestHostAssetRefsJoinTheAssembledStack(t *testing.T) {
	ref := assets.Ref{Kind: "agent", Name: "writer", Version: "1", Digest: assets.Digest([]byte("definition"))}
	h := hostWith(map[string]model.Model{"": fake.New(fake.Config{})})
	h.AssetRefs = func(def agent.Definition) ([]assets.Ref, error) {
		if def.Name != "writer" {
			t.Fatalf("definition = %q", def.Name)
		}
		return []assets.Ref{ref}, nil
	}
	hs, err := host.Assemble(agent.Definition{Name: "writer", NoGeneralPurpose: true}, h)
	if err != nil {
		t.Fatal(err)
	}
	defer hs.Close()
	if !slices.Contains(names(hs.Middleware), "assets") {
		t.Fatalf("middleware = %v", names(hs.Middleware))
	}
}

func TestHarnessesRebuildWhenAssetRefsChange(t *testing.T) {
	mkref := func(version string) assets.Ref {
		return assets.Ref{Kind: "agent", Name: "writer", Version: version, Digest: assets.Digest([]byte(version))}
	}
	current := mkref("1")
	h := hostWith(map[string]model.Model{"": fake.New(fake.Config{})})
	h.AssetRefs = func(agent.Definition) ([]assets.Ref, error) { return []assets.Ref{current}, nil }
	hs := host.NewHarnesses(h)
	defer hs.Close()
	def := agent.Definition{Name: "writer", NoGeneralPurpose: true}
	first, err := hs.Get(def)
	if err != nil {
		t.Fatal(err)
	}
	current = mkref("2")
	second, err := hs.Get(def)
	if err != nil {
		t.Fatal(err)
	}
	find := func(mws []agent.Middleware) []assets.Ref {
		for _, mw := range mws {
			if refs := agentmw.Refs(mw); refs != nil {
				return refs
			}
		}
		return nil
	}
	if got := find(first.Middleware); len(got) != 1 || got[0].Version != "1" {
		t.Fatalf("first refs = %v", got)
	}
	if got := find(second.Middleware); len(got) != 1 || got[0].Version != "2" {
		t.Fatalf("second refs = %v", got)
	}
}

func TestHarnessesKeepsReplacedHarnessUsable(t *testing.T) {
	mcpFake := &mcptest.Server{Era: mcptest.Modern}
	httpSrv := httptest.NewServer(mcpFake.Handler())
	t.Cleanup(httpSrv.Close)
	mkref := func(version string) assets.Ref {
		return assets.Ref{Kind: "agent", Name: "writer", Version: version, Digest: assets.Digest([]byte(version))}
	}
	current := mkref("1")
	h := hostWith(map[string]model.Model{"": fake.New(fake.Config{})})
	h.Options = append(h.Options, deep.WithMCPServers(mcp.ServerConfig{Name: "docs", URL: httpSrv.URL}))
	h.AssetRefs = func(agent.Definition) ([]assets.Ref, error) { return []assets.Ref{current}, nil }
	hs := host.NewHarnesses(h)
	t.Cleanup(func() { hs.Close() })
	def := agent.Definition{Name: "writer", NoGeneralPurpose: true}
	first, err := hs.Get(def)
	if err != nil {
		t.Fatal(err)
	}
	var echo tool.Tool
	for _, tl := range first.Tools {
		if strings.Contains(tl.Spec().Name, "echo") {
			echo = tl
			break
		}
	}
	if echo == nil {
		t.Fatalf("first harness tools lack MCP echo")
	}
	current = mkref("2")
	if _, err := hs.Get(def); err != nil {
		t.Fatal(err)
	}
	res, err := echo.Execute(context.Background(), tool.Call{Input: json.RawMessage(`{"x":1}`)})
	if err != nil || res.IsError {
		t.Fatalf("replaced harness MCP tool = %#v, %v", res, err)
	}
}
