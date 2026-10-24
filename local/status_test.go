package local_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
)

func TestClientExposesSkillsInstructionsAndMCPStatus(t *testing.T) {
	cfg := t.TempDir()
	t.Setenv("THREADS3_CONFIG_DIR", cfg)
	ws := t.TempDir()
	os.WriteFile(filepath.Join(ws, "AGENTS.md"), []byte("项目约定：先写测试\n"), 0o644)
	os.WriteFile(filepath.Join(cfg, "AGENTS.md"), []byte("全局约定\n"), 0o644)
	sk := filepath.Join(ws, ".threads3", "skills", "deploy")
	os.MkdirAll(sk, 0o755)
	os.WriteFile(filepath.Join(sk, "SKILL.md"), []byte("---\nname: deploy\ndescription: 部署项目\n---\n步骤…"), 0o644)
	os.WriteFile(filepath.Join(cfg, "mcp.json"), []byte(`{"mcpServers":{"broken":{"command":"/nonexistent/binary-xyz"}}}`), 0o600)
	c, err := local.Open(context.Background(), local.Config{Workspace: ws, Model: fake.New(fake.Config{}), ConfigDir: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	files, err := c.Instructions()
	if err != nil || len(files) == 0 {
		t.Fatalf("instructions: %v %v", files, err)
	}
	var all strings.Builder
	for _, f := range files {
		all.WriteString(f.Path + ":" + f.Content)
	}
	if !strings.Contains(all.String(), "项目约定") || !strings.Contains(all.String(), "全局约定") {
		t.Fatalf("instructions: %s", all.String())
	}
	if s, ok := c.Skills().Get("deploy"); !ok || s.Description != "部署项目" {
		t.Fatalf("skills: %+v", c.Skills())
	}
	st := c.MCPStatus()
	if len(st) != 1 || st[0].Name != "broken" || st[0].Status != "failed" || st[0].Error == "" || len(st[0].Tools) != 0 {
		t.Fatalf("mcp status: %+v", st)
	}
	if c.ConfigDir() != cfg || c.Workspace() != ws && !strings.HasSuffix(c.Workspace(), filepath.Base(ws)) {
		t.Fatalf("dirs: %s %s", c.ConfigDir(), c.Workspace())
	}
	off, _ := local.Open(context.Background(), local.Config{Workspace: t.TempDir(), Model: fake.New(fake.Config{}), ConfigDir: t.TempDir(), NoInstructions: true, NoMCP: true})
	defer off.Close()
	if f, _ := off.Instructions(); len(f) != 0 {
		t.Fatalf("NoInstructions: %v", f)
	}
}

func TestMCPStatusOfALiveServer(t *testing.T) {
	cfg := mcpStdioConfig(t, "")
	c, err := local.Open(context.Background(), local.Config{Workspace: t.TempDir(), Model: fake.New(fake.Config{}), ConfigDir: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	st := c.MCPStatus()
	if len(st) != 1 || st[0].Name != "srv" || st[0].Status != "ok" || st[0].Era != "modern" || len(st[0].Tools) == 0 {
		t.Fatalf("status: %+v", st)
	}
}
