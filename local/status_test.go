package local_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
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
	off, _ := local.Open(context.Background(), local.Config{Workspace: t.TempDir(), Model: fake.New(fake.Config{}), ConfigDir: t.TempDir(), NoInstructions: true, NoMCP: true, NoHooks: true})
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

func fakeToolCall(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{ID: "m-" + id, Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func TestStateDirIsUnreachableForFileToolsAndSandboxedBash(t *testing.T) {
	t.Setenv("THREADS3_CONFIG_DIR", t.TempDir())
	ws := t.TempDir()
	m := fake.New(fake.Config{Steps: []fake.Step{
		fakeToolCall("c1", "read_file", `{"path":".threads3/server.token"}`),
		fakeToolCall("c2", "bash", `{"command":"cat .threads3/server.token"}`),
		fakeToolCall("c3", "bash", `{"command":"cat visible.txt"}`),
		{Message: &schema.Message{ID: "end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
	}})
	os.WriteFile(filepath.Join(ws, "visible.txt"), []byte("VISIBLE-FILE"), 0o644)
	c, err := local.Open(context.Background(), local.Config{Workspace: ws, Model: m, ConfigDir: t.TempDir(), NoInstructions: true, NoMCP: true, NoHooks: true, Coding: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := os.WriteFile(filepath.Join(ws, ".threads3", "server.token"), []byte("TOP-SECRET-TOKEN"), 0o600); err != nil {
		t.Fatal(err)
	}
	def := presets.CodingDefinition(policy.ModeFullAuto, sandbox.ModeWorkspaceWrite)
	ref, err := c.Start(context.Background(), def, "go", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(runtime.WithScope(context.Background(), "local"), 60*time.Second)
	defer cancel()
	if _, err := c.WaitTerminal(ctx, ref.RunID); err != nil {
		t.Fatal(err)
	}
	v, _ := c.Get(ctx, ref.RunID)
	var got []string
	for _, call := range v.Calls {
		var b strings.Builder
		for _, bl := range call.Result.Content {
			b.WriteString(bl.Text)
		}
		got = append(got, call.Name+"|"+b.String())
		if strings.Contains(b.String(), "TOP-SECRET-TOKEN") {
			t.Fatalf("the token reached the model via %s: %s", call.Name, b.String())
		}
	}
	if len(got) != 3 || !strings.Contains(got[0], "path is not accessible") || !strings.Contains(got[2], "VISIBLE-FILE") {
		t.Fatalf("calls: %q", got)
	}
	if goruntime.GOOS == "darwin" && strings.Contains(got[1], "TOP-SECRET") {
		t.Fatalf("sandboxed cat: %q", got[1])
	}
}

// hooks.json loaded at Open applies from the first run (not only after
// ReloadHooks); NoHooks keeps it out independently of NoMCP.
func TestOpenInstallsUserHooks(t *testing.T) {
	for _, noHooks := range []bool{false, true} {
		cfgDir, ws := t.TempDir(), t.TempDir()
		os.WriteFile(filepath.Join(cfgDir, "hooks.json"), []byte(`{"hooks":{"PreToolUse":[{"matcher":"read_file","command":"exit 2","timeout":5}]}}`), 0o600)
		os.WriteFile(filepath.Join(ws, "a.txt"), []byte("CONTENT"), 0o644)
		m := fake.New(fake.Config{Steps: []fake.Step{
			fakeToolCall("c1", "read_file", `{"path":"a.txt"}`),
			{Message: &schema.Message{ID: "end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}},
		}})
		c, err := local.Open(context.Background(), local.Config{Workspace: ws, Model: m, ConfigDir: cfgDir, NoInstructions: true, NoMCP: true, NoHooks: noHooks, Coding: true})
		if err != nil {
			t.Fatal(err)
		}
		v, err := c.Run(runtime.WithScope(context.Background(), "local"), presets.CodingDefinition(policy.ModeFullAuto, sandbox.ModeNone), "go")
		c.Close()
		if err != nil || len(v.Calls) != 1 {
			t.Fatalf("%v %+v", err, v.Calls)
		}
		var text string
		for _, b := range v.Calls[0].Result.Content {
			text += b.Text
		}
		if blocked := !strings.Contains(text, "CONTENT"); blocked == noHooks {
			t.Fatalf("noHooks=%v: %q", noHooks, text)
		}
	}
}

// Available drops the preset's tools an instance turned off.
func TestAvailableFollowsTheRegistry(t *testing.T) {
	c, err := local.Open(context.Background(), local.Config{Workspace: t.TempDir(), Model: fake.New(fake.Config{}), ConfigDir: t.TempDir(),
		NoInstructions: true, NoMCP: true, NoHooks: true, NoMemory: true, NoWebTools: true, Coding: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got := c.Available(local.CodingToolNames())
	if !slices.Contains(got, "read_file") || slices.Contains(got, "web_fetch") || slices.Contains(got, "memory_write") {
		t.Fatalf("%v", got)
	}
}
