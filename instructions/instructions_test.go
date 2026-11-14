package instructions

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadOrdering(t *testing.T) {
	home := t.TempDir()
	repo := t.TempDir()
	// Git root marker.
	if err := os.Mkdir(filepath.Join(repo, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	ws := filepath.Join(repo, "sub", "dir")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}

	write := func(p, s string) {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(home, "AGENTS.md"), "GLOBAL")
	write(filepath.Join(repo, "AGENTS.md"), "ROOT")
	write(filepath.Join(repo, "sub", "AGENTS.md"), "MID")
	write(filepath.Join(ws, "AGENTS.md"), "LEAF")

	files, err := Load(ws, home)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 4 {
		t.Fatalf("files = %d, want 4", len(files))
	}
	want := []string{"GLOBAL", "ROOT", "MID", "LEAF"}
	for i, w := range want {
		if !strings.Contains(files[i].Content, w) {
			t.Fatalf("files[%d] = %q, want %q", i, files[i].Content, w)
		}
		if len(files[i].Digest) != 64 {
			t.Fatalf("digest %q", files[i].Digest)
		}
	}
	// Workspace-relative paths for in-workspace files.
	if files[3].Path != "AGENTS.md" {
		t.Fatalf("leaf path = %q", files[3].Path)
	}
}

func TestLoadNoGitRoot(t *testing.T) {
	ws := t.TempDir()
	if err := os.WriteFile(filepath.Join(ws, "AGENTS.md"), []byte("WS"), 0o644); err != nil {
		t.Fatal(err)
	}
	files, err := Load(ws, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Without a git root the workspace itself is the only dir scanned —
	// but a parent AGENTS.md must not leak in.
	if len(files) != 1 || !strings.Contains(files[0].Content, "WS") {
		t.Fatalf("files = %+v", files)
	}
}

func TestLoadTruncation(t *testing.T) {
	ws := t.TempDir()
	big := strings.Repeat("x", FileLimit+100)
	if err := os.WriteFile(filepath.Join(ws, "AGENTS.md"), []byte(big), 0o644); err != nil {
		t.Fatal(err)
	}
	files, err := Load(ws, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 {
		t.Fatalf("files = %d", len(files))
	}
	if len(files[0].Content) > FileLimit+32 || !strings.Contains(files[0].Content, "truncated") {
		t.Fatalf("truncation note missing: %d bytes", len(files[0].Content))
	}
}

func TestLoadTotalCap(t *testing.T) {
	ws := t.TempDir()
	home := t.TempDir()
	forty := strings.Repeat("y", 40*1024)
	for _, p := range []string{
		filepath.Join(home, "AGENTS.md"),
		filepath.Join(ws, "AGENTS.md"),
	} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(forty), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	files, err := Load(ws, home)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, f := range files {
		total += len(f.Content)
	}
	if total > TotalLimit {
		t.Fatalf("total = %d > %d", total, TotalLimit)
	}
}

func TestLoadMissing(t *testing.T) {
	files, err := Load(t.TempDir(), t.TempDir())
	if err != nil || len(files) != 0 {
		t.Fatalf("files = %+v err %v", files, err)
	}
}

func TestStripHTMLCommentsAndWrapGuidelines(t *testing.T) {
	ws := t.TempDir()
	if err := os.WriteFile(filepath.Join(ws, "AGENTS.md"), []byte("Rule 1\n<!-- secret author note -->\nRule 2"), 0o644); err != nil {
		t.Fatal(err)
	}
	files, err := Load(ws, "")
	if err != nil || len(files) != 1 {
		t.Fatalf("files=%+v err=%v", files, err)
	}
	if strings.Contains(files[0].Content, "secret author note") || !strings.Contains(files[0].Content, "Rule 1") || !strings.Contains(files[0].Content, "Rule 2") {
		t.Fatalf("content=%q", files[0].Content)
	}
	wrapped := Wrap(files[0])
	if !strings.Contains(wrapped, "<instruction_guidelines>") {
		t.Fatalf("missing guidelines in wrapped output: %q", wrapped)
	}
}

func TestLoadWithNamesAndCaps(t *testing.T) {
	ws := t.TempDir()
	os.WriteFile(filepath.Join(ws, "AGENTS.md"), []byte("agents"), 0o644)
	os.WriteFile(filepath.Join(ws, "CLAUDE.md"), []byte("claude rules that are long"), 0o644)
	fs, err := LoadWith(ws, "", Options{Names: []string{"AGENTS.md", "CLAUDE.md"}, FileLimit: 6})
	if err != nil || len(fs) != 2 || fs[0].Content != "agents" || fs[1].Content != "claude"+truncationNote {
		t.Fatalf("%+v %v", fs, err)
	}
	if fs, _ := Load(ws, ""); len(fs) != 1 {
		t.Fatalf("default names: %+v", fs)
	}
}
