package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestScaffoldBuildsAndPassesItsTests(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "myagent")
	devnull, _ := os.Open(os.DevNull)
	defer devnull.Close()
	if err := scaffold([]string{"-framework", "../..", "-module", "example.com/myagent", dir}, devnull); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"go.mod", "main.go", "main_test.go", "README.md", ".gitignore"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Fatal(err)
		}
	}
	mod, _ := os.ReadFile(filepath.Join(dir, "go.mod"))
	if !strings.Contains(string(mod), "module example.com/myagent") || !strings.Contains(string(mod), "replace github.com/threads3/threads3 =>") {
		t.Fatalf("go.mod:\n%s", mod)
	}
	if err := scaffold([]string{dir}, devnull); err == nil {
		t.Fatal("scaffolding into a non-empty directory succeeded")
	}
	if err := scaffold([]string{"-module", "bad module", filepath.Join(t.TempDir(), "x")}, devnull); err == nil {
		t.Fatal("invalid module path accepted")
	}
	if testing.Short() {
		return
	}
	// the generated project compiles and its scripted-model test passes
	// (dependencies from the module cache, else the configured proxy: a
	// fresh machine has not downloaded what tidy resolves for tests)
	for _, args := range [][]string{{"mod", "tidy"}, {"vet", "./..."}, {"test", "./..."}} {
		cmd := exec.Command("go", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, out)
		}
	}
}
