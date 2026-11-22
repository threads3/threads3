package backend

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestParseIgnore(t *testing.T) {
	pats := parseIgnore("", []byte(`
# comment
*.log
dist/
!important.log
/root.txt
docs/**/tmp
**/gen.go
`))
	ig := &ignores{pats: pats}
	cases := map[string]bool{
		"a.log":            true,
		"sub/b.log":        true,
		"important.log":    false,
		"root.txt":         true,
		"sub/root.txt":     false,
		"docs/x/tmp":       true,
		"docs/a/b/tmp":     true,
		"docs/tmp/x":       false, // docs/**/tmp matches the dir, not inside
		"gen.go":           true,
		"deep/nest/gen.go": true,
		"src/main.go":      false,
	}
	for p, want := range cases {
		if got := ig.ignored(p, false); got != want {
			t.Errorf("ignored(%q) = %v, want %v", p, got, want)
		}
	}
	if !ig.ignored("dist", true) {
		t.Error("dist dir should be ignored")
	}
	if ig.ignored("dist/x.go", false) {
		t.Error("dist/ is dir-only; the walk prunes it before reaching children")
	}
}

func TestIgnoreNegationAfterMatch(t *testing.T) {
	ig := &ignores{}
	ig.load(".", []byte("*.log\n"))
	ig.load("sub", []byte("!keep.log\n"))
	if !ig.ignored("sub/x.log", false) {
		t.Error("x.log ignored")
	}
	if ig.ignored("sub/keep.log", false) {
		t.Error("keep.log re-included by deeper .gitignore")
	}
}

func TestListPrunesGitignored(t *testing.T) {
	root := t.TempDir()
	write := func(p, s string) {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, p)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, p), []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(".gitignore", "dist/\n*.log\n")
	write("dist/out.js", "x")
	write("src/main.go", "package main\n")
	write("src/debug.log", "x")
	write("src/.gitignore", "!keep.log\n")
	write("src/keep.log", "x")
	b := Filesystem(root)
	got, err := b.List(context.Background(), "/", true)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, fi := range got {
		names = append(names, fi.Path)
	}
	for _, banned := range []string{"/dist/out.js", "/src/debug.log"} {
		for _, n := range names {
			if n == banned {
				t.Errorf("%s should be gitignored, listing: %v", banned, names)
			}
		}
	}
	found := map[string]bool{"/src/main.go": false, "/src/keep.log": false, "/src/.gitignore": false}
	for _, n := range names {
		if _, ok := found[n]; ok {
			found[n] = true
		}
	}
	for n, ok := range found {
		if !ok {
			t.Errorf("%s missing from listing %v", n, names)
		}
	}
	// searching inside an ignored directory still works
	sub, err := b.List(context.Background(), "/dist", true)
	if err != nil {
		t.Fatal(err)
	}
	if len(sub) != 1 || sub[0].Path != "/dist/out.js" {
		t.Fatalf("listing inside ignored dir: %v", sub)
	}
	// non-recursive listing keeps everything visible
	top, err := b.List(context.Background(), "/", false)
	if err != nil {
		t.Fatal(err)
	}
	var sawDist bool
	for _, fi := range top {
		if fi.Path == "/dist" {
			sawDist = true
		}
	}
	if !sawDist {
		t.Errorf("non-recursive listing should show dist: %v", top)
	}
}
