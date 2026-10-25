package commands

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, p, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestLoadNaming(t *testing.T) {
	ws, cd := t.TempDir(), t.TempDir()
	write(t, filepath.Join(ws, ".threads3/commands/git/pr.md"), "do pr")
	write(t, filepath.Join(ws, ".threads3/commands/explain.md"), "---\ndescription: 解释代码\nargument-hint: <file>\n---\nexplain $ARGUMENTS")
	write(t, filepath.Join(cd, "commands/u.md"), "user one")
	write(t, filepath.Join(ws, ".threads3/commands/Bad Name/x.md"), "bad")
	res := Load(cd, ws)
	names := map[string]Command{}
	for _, c := range res.Commands {
		names[c.Name] = c
	}
	if names["git:pr"].Body != "do pr" || names["git:pr"].Scope != "project" {
		t.Fatalf("git:pr: %+v", names["git:pr"])
	}
	ex := names["explain"]
	if ex.Description != "解释代码" || ex.ArgumentHint != "<file>" || ex.Body != "explain $ARGUMENTS" {
		t.Fatalf("frontmatter: %+v", ex)
	}
	if names["u"].Scope != "user" {
		t.Fatalf("user scope: %+v", names["u"])
	}
	if len(res.Warnings) == 0 {
		t.Error("bad name should warn")
	}
}

func TestProjectOverridesUser(t *testing.T) {
	ws, cd := t.TempDir(), t.TempDir()
	write(t, filepath.Join(cd, "commands/x.md"), "user body")
	write(t, filepath.Join(ws, ".threads3/commands/x.md"), "project body")
	res := Load(cd, ws)
	if len(res.Commands) != 1 || res.Commands[0].Body != "project body" || res.Commands[0].Scope != "project" {
		t.Fatalf("override: %+v", res.Commands)
	}
	if len(res.Warnings) == 0 {
		t.Error("override should warn")
	}
}

func TestExpand(t *testing.T) {
	c := Command{Name: "x", Body: "fix $1 in $2"}
	if got := Expand(c, "a.go dir b"); got != "fix a.go in dir" {
		t.Fatalf("expand: %q", got)
	}
	c2 := Command{Name: "y", Body: "all: $ARGUMENTS"}
	if got := Expand(c2, "one \"two three\""); got != "all: one \"two three\"" {
		t.Fatalf("args: %q", got)
	}
	c3 := Command{Name: "z", Body: "no placeholder"}
	if got := Expand(c3, "extra args"); !strings.Contains(got, "Arguments: extra args") {
		t.Fatalf("append: %q", got)
	}
	// quoted args respected
	parts := splitArgs(`a "b c" 'd e'`)
	if len(parts) != 3 || parts[1] != "b c" || parts[2] != "d e" {
		t.Fatalf("split: %v", parts)
	}
}

func TestLimitsAndSymlink(t *testing.T) {
	ws, cd := t.TempDir(), t.TempDir()
	outside := filepath.Join(t.TempDir(), "out.md")
	write(t, outside, "escaped")
	link := filepath.Join(ws, ".threads3/commands/link.md")
	os.MkdirAll(filepath.Dir(link), 0755)
	os.Symlink(outside, link)
	big := filepath.Join(ws, ".threads3/commands/big.md")
	write(t, big, strings.Repeat("x", 40000))
	res := Load(cd, ws)
	if len(res.Commands) != 0 {
		t.Fatalf("escaped + oversized should be skipped: %+v", res.Commands)
	}
	if len(res.Warnings) < 2 {
		t.Fatalf("warnings: %v", res.Warnings)
	}
}
