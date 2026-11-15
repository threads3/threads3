package deep_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/tool"
)

// Memory and skills are read from the agent's backend on every call: the
// agent writes AGENTS.md and a skill, and the next call sees both.
func TestMemoryAndSkillsFromBackend(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("w1", "write_file", `{"file_path":"/AGENTS.md","content":"Always answer in French."}`),
		call("w2", "write_file", `{"file_path":"/skills/haiku/SKILL.md","content":"---\nname: haiku\ndescription: write haiku\n---\nUse 5-7-5."}`),
		call("s", "skill", `{"name":"haiku"}`),
		text("ok"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithMemory("/AGENTS.md"), deep.WithSkills("/skills"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if first := m.Requests()[0].System; strings.Contains(first, "French") || strings.Contains(first, "## Skills") {
		t.Fatalf("memory before it was written: %q", first)
	}
	last := m.Requests()[3].System
	if !strings.Contains(last, "Always answer in French.") || !strings.Contains(last, "- haiku — write haiku") {
		t.Fatalf("system after writes: %q", last)
	}
	if !strings.Contains(toolText(res, "s"), "Use 5-7-5.") {
		t.Fatalf("skill tool: %q", toolText(res, "s"))
	}
}

func TestMemoryAndSkillsFromDisk(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "AGENTS.md"), []byte("disk memory"), 0o644)
	os.MkdirAll(filepath.Join(dir, "skills", "x"), 0o755)
	os.WriteFile(filepath.Join(dir, "skills", "x", "SKILL.md"), []byte("---\nname: x\ndescription: disk skill\n---\nbody"), 0o644)
	m := fake.New(fake.Config{Steps: []fake.Step{text("ok")}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithMemory(filepath.Join(dir, "AGENTS.md")), deep.WithSkills(filepath.Join(dir, "skills")))
	a.Run(ctx, "q")
	sys := m.Requests()[0].System
	if !strings.Contains(sys, "disk memory") || !strings.Contains(sys, "- x — disk skill") {
		t.Fatalf("system: %q", sys)
	}
}

// countingBackend counts reads per path.
type countingBackend struct {
	deep.Backend
	mu    sync.Mutex
	reads map[string]int
}

func (c *countingBackend) Read(ctx context.Context, p string) ([]byte, error) {
	c.mu.Lock()
	c.reads[p]++
	c.mu.Unlock()
	return c.Backend.Read(ctx, p)
}

// Backend skills are read once while their listing is unchanged.
func TestBackendSkillsAreCached(t *testing.T) {
	fsb := deep.FilesystemBackend(t.TempDir())
	_ = fsb.Write(ctx, "/skills/x/SKILL.md", []byte("---\nname: x\ndescription: cached skill\n---\nbody"))
	b := &countingBackend{Backend: fsb, reads: map[string]int{}}
	m := fake.New(fake.Config{Steps: []fake.Step{call("l", "ls", `{}`), call("l2", "ls", `{}`), text("ok")}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithBackend(b), deep.WithSkills("/skills"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Run(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if n := b.reads["/skills/x/SKILL.md"]; n != 1 || !strings.Contains(m.Requests()[2].System, "cached skill") {
		t.Fatalf("SKILL.md read %d times", n)
	}
}

// Skill tools appear only after their skill was read; a call before is
// refused; a resolver maps include_tools names to tools at run time.
func TestSkillToolsAreGatedBySkillReads(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "linear"), 0o755)
	os.WriteFile(filepath.Join(dir, "linear", "SKILL.md"), []byte("---\nname: linear\ndescription: file issues\nmetadata:\n  include_tools: create_issue linear_mcp\n---\nUse create_issue."), 0o644)
	var created, resolved int
	mk := func(name string, n *int) tool.Tool {
		return tool.Func(tool.Spec{Name: name, Version: "1", Effect: tool.EffectReadOnly, Description: name},
			func(context.Context, tool.Call) (tool.Result, error) {
				*n++
				return tool.TextResult("ok "+name, false), nil
			})
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("early", "create_issue", `{}`),
		call("s", "skill", `{"name":"linear"}`),
		call("late", "create_issue", `{}`),
		call("mcp", "mcp_linear_list_ab12", `{}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithSkills(dir),
		deep.WithSkillTools(mk("create_issue", &created)),
		deep.WithSkillToolResolver(func(name string, _ *agentkit.Runtime) []tool.Tool {
			if name == "linear_mcp" {
				return []tool.Tool{mk("mcp_linear_list_ab12", &resolved)}
			}
			return nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("file a bug"))
	if err != nil {
		t.Fatal(err)
	}
	names := func(i int) (out []string) {
		for _, d := range m.Requests()[i].Tools {
			out = append(out, d.Name)
		}
		return out
	}
	if slices.Contains(names(0), "create_issue") || slices.Contains(names(0), "mcp_linear_list_ab12") {
		t.Fatalf("skill tools offered before the read: %v", names(0))
	}
	if !slices.Contains(names(2), "create_issue") || !slices.Contains(names(2), "mcp_linear_list_ab12") {
		t.Fatalf("skill tools missing after the read: %v", names(2))
	}
	if !strings.Contains(toolText(res, "early"), "read the skill") || created != 1 || resolved != 1 || !strings.Contains(toolText(res, "mcp"), "ok mcp_linear_list_ab12") {
		t.Fatalf("early %q created %d resolved %d mcp %q", toolText(res, "early"), created, resolved, toolText(res, "mcp"))
	}
}

// Pinned skills are in the prompt without a skill call, until unpinned.
func TestPinnedSkills(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "skills", "haiku"), 0o755)
	os.WriteFile(filepath.Join(dir, "skills", "haiku", "SKILL.md"), []byte("---\nname: haiku\ndescription: write haiku\n---\nUse 5-7-5."), 0o644)
	m := fake.New(fake.Config{Steps: []fake.Step{text("one"), text("two"), text("three")}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithSkills(filepath.Join(dir, "skills")))
	if _, err := a.Invoke(ctx, "t", deep.PromptWithSkills("/haiku about rain", "haiku", "nope")); err != nil {
		t.Fatal(err)
	}
	a.Invoke(ctx, "t", agentkit.Prompt("again"))
	a.Invoke(ctx, "t", deep.PromptWithSkills("plain"))
	reqs := m.Requests()
	if !strings.Contains(reqs[0].System, "## Pinned skill: haiku\n") || !strings.Contains(reqs[0].System, "Use 5-7-5.") || strings.Contains(reqs[0].System, "nope") {
		t.Fatalf("pinned: %q", reqs[0].System)
	}
	if !strings.Contains(reqs[1].System, "Pinned skill: haiku") || strings.Contains(reqs[2].System, "Pinned skill") {
		t.Fatalf("persist / unpin: %q | %q", reqs[1].System, reqs[2].System)
	}
}
