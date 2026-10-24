package skills

import (
	"os"
	"path/filepath"
	"testing"
)

func writeSkill(t *testing.T, dir, name, body string) string {
	t.Helper()
	d := filepath.Join(dir, name)
	if err := os.MkdirAll(d, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d, "SKILL.md"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestLoadCatalog(t *testing.T) {
	root := t.TempDir()
	writeSkill(t, root, "alpha", `---
name: alpha-skill
description: does alpha things
other-key: ignored
---
# Alpha
body text`)
	writeSkill(t, root, "beta", `---
description: has no name
---
beta body`)
	// No frontmatter at all.
	writeSkill(t, root, "gamma", "plain body no frontmatter")
	// Not a skill (no SKILL.md).
	if err := os.MkdirAll(filepath.Join(root, "notaskill"), 0o755); err != nil {
		t.Fatal(err)
	}

	c := Load(root, filepath.Join(root, "missing-dir"))
	if len(c.Skills) != 3 {
		t.Fatalf("skills = %+v", c.Skills)
	}
	alpha, ok := c.Get("alpha-skill")
	if !ok {
		t.Fatal("alpha-skill missing")
	}
	if alpha.Description != "does alpha things" || len(alpha.Digest) != 64 {
		t.Fatalf("alpha = %+v", alpha)
	}
	if _, ok := c.Get("beta"); !ok {
		t.Fatal("beta should fall back to dir name")
	}
	if _, ok := c.Get("gamma"); !ok {
		t.Fatal("gamma without frontmatter should load with dir name")
	}
}

func TestDuplicateNames(t *testing.T) {
	d1, d2 := t.TempDir(), t.TempDir()
	writeSkill(t, d1, "one", `---
name: dup
description: first
---`)
	writeSkill(t, d2, "two", `---
name: dup
description: second
---`)
	c := Load(d1, d2)
	if len(c.Skills) != 1 || c.Skills[0].Description != "first" {
		t.Fatalf("first dir must win: %+v", c.Skills)
	}
	if len(c.Warnings) != 1 {
		t.Fatalf("warnings = %+v", c.Warnings)
	}
}
