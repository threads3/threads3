package agents

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad(t *testing.T) {
	user, proj := t.TempDir(), t.TempDir()
	write := func(dir, name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(user, "reviewer.md", "---\ndescription: review diffs\nmodel: fast\ntools: read_file, grep\n---\nYou review.\n")
	write(user, "bad.md", "---\nmodel: x\n---\nno description\n")
	write(user, "UPPER.md", "---\ndescription: bad name\n---\nx\n")
	write(user, "dup.md", "---\ndescription: user dup\n---\nuser prompt\n")
	write(proj, "dup.md", "---\ndescription: project dup\n---\nproject prompt\n")
	write(proj, "helper.md", "no frontmatter — skipped (no description)\n")

	got := Load(user, proj)
	if len(got) != 2 {
		t.Fatalf("agents: %+v", got)
	}
	if got[0].Name != "dup" || got[0].Description != "project dup" || got[0].Prompt != "project prompt" {
		t.Errorf("project should override user: %+v", got[0])
	}
	r := got[1]
	if r.Name != "reviewer" || r.Model != "fast" || len(r.Tools) != 2 || r.Tools[1] != "grep" {
		t.Errorf("reviewer: %+v", r)
	}
	d := DefinitionOf(r)
	if d.Name != "reviewer" || d.Instructions != "You review." || d.Model != "fast" || len(d.Tools) != 2 {
		t.Errorf("definition: %+v", d)
	}
	if len(Load(filepath.Join(user, "missing"))) != 0 {
		t.Error("missing dir")
	}
}
