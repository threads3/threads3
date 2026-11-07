package deep_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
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
	if !strings.Contains(last, "Always answer in French.") || !strings.Contains(last, "- haiku: write haiku") {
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
	if !strings.Contains(sys, "disk memory") || !strings.Contains(sys, "- x: disk skill") {
		t.Fatalf("system: %q", sys)
	}
}
