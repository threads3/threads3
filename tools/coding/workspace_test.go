package coding

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/tool"
)

func TestWorkspaceBackend(t *testing.T) {
	root := t.TempDir()
	state := filepath.Join(root, ".threads3")
	_ = os.MkdirAll(state, 0o755)
	_ = os.WriteFile(filepath.Join(state, "server.token"), []byte("secret"), 0o600)
	ctx := tool.WithCall(context.Background(), tool.Call{Workdir: root, HiddenPaths: []string{state}})
	w := Workspace()
	if err := w.Write(ctx, filepath.Join(root, "src/a.go"), []byte("package a")); err != nil {
		t.Fatal(err)
	}
	if b, err := w.Read(ctx, filepath.Join(root, "src/a.go")); err != nil || string(b) != "package a" {
		t.Fatalf("read via the real path: %q %v", b, err)
	}
	if _, err := w.Read(ctx, filepath.Join(state, "server.token")); err == nil {
		t.Fatal("hidden state dir readable")
	}
	if _, err := w.Read(ctx, "/../../etc/passwd"); err == nil || strings.Contains(err.Error(), "did you mean") {
		t.Fatalf("escaped the workspace: %v", err)
	}
	// a repository-rooted path is refused with the relative path to use
	if _, err := w.Read(ctx, "/src/a.go"); err == nil || !strings.Contains(err.Error(), `did you mean "src/a.go"?`) {
		t.Fatalf("repository-rooted path: %v", err)
	}
	if _, err := w.List(ctx, "/", false); err == nil || !strings.Contains(err.Error(), `did you mean "."?`) {
		t.Fatalf("root listing: %v", err)
	}
	// no hint into hidden paths or for missing ones
	for _, p := range []string{"/.threads3/server.token", "/src/missing.go"} {
		if _, err := w.Read(ctx, p); err == nil || strings.Contains(err.Error(), "did you mean") {
			t.Fatalf("%s: %v", p, err)
		}
	}
	files, err := w.List(ctx, root, true)
	if err != nil || len(files) != 1 || files[0].Path != filepath.ToSlash(filepath.Join(root, "src", "a.go")) {
		t.Fatalf("list: %+v %v", files, err)
	}
	target := filepath.Join(root, "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "inside.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	listed, err := backend.Composite(w, map[string]backend.Backend{}).List(ctx, link, false)
	if err != nil || len(listed) != 1 || listed[0].Path != filepath.ToSlash(filepath.Join(link, "inside.txt")) {
		t.Fatalf("symlink list: %+v %v", listed, err)
	}
	if err := w.Delete(ctx, root); err == nil {
		t.Fatal("deleted the workspace root")
	}
	if _, err := Workspace().Read(context.Background(), filepath.Join(root, "src/a.go")); err == nil {
		t.Fatal("worked without a call")
	}
}

func TestWorkspaceDeleteRemovesSymlinkNotTarget(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target.txt")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link.txt")
	if err := os.Symlink("target.txt", link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	ctx := tool.WithCall(context.Background(), tool.Call{Workdir: root})
	if err := Workspace().Delete(ctx, link); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "keep" {
		t.Fatalf("delete removed the symlink target: %q, %v", data, err)
	}
	if _, err := os.Lstat(link); !os.IsNotExist(err) {
		t.Fatalf("symlink still exists: %v", err)
	}
}

func TestWorkspaceDeleteRefusesSymlinkedWorkspaceRoot(t *testing.T) {
	real := t.TempDir()
	parent := t.TempDir()
	link := filepath.Join(parent, "workspace")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	ctx := tool.WithCall(context.Background(), tool.Call{Workdir: link})
	if err := Workspace().Delete(ctx, link); err == nil {
		t.Fatal("deleted a symlinked workspace root")
	}
	if target, err := os.Readlink(link); err != nil || target != real {
		t.Fatalf("workspace root symlink changed: %q, %v", target, err)
	}
}

func TestWorkspaceWithMounts(t *testing.T) {
	root := t.TempDir()
	ctx := tool.WithCall(context.Background(), tool.Call{Workdir: root, Scope: "s", TaskID: "t1"})
	w := WorkspaceWith(Mount{Prefix: "/task/", Backend: &MemoryBackend{}})
	if err := w.Write(ctx, "/task/notes/a.md", []byte("hi")); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(ctx, filepath.Join(root, "src/b.go"), []byte("package b")); err != nil {
		t.Fatal(err)
	}
	if b, err := w.Read(ctx, "/task/notes/a.md"); err != nil || string(b) != "hi" {
		t.Fatalf("mount read: %q %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(root, "task")); err == nil {
		t.Fatal("mounted write landed in the workspace")
	}
	top, err := w.List(ctx, "/task", false)
	if err != nil || len(top) != 1 || top[0].Path != "/task/notes" || !top[0].IsDir {
		t.Fatalf("mount listing: %+v %v", top, err)
	}
	ws, _ := w.List(ctx, root, true)
	mounted, _ := w.List(ctx, "/task", true)
	if len(ws) != 1 || len(mounted) != 1 {
		t.Fatalf("recursive listings: %+v %+v", ws, mounted)
	}
}

func TestWorkspaceHostPathWindowsDrive(t *testing.T) {
	if got := workspaceHostPath("/C:/repo/a.txt", true); got != "C:\\repo\\a.txt" {
		t.Fatalf("got %q", got)
	}
	if !insideWorkspace("C:\\repo\\a.txt", "c:\\repo", true) {
		t.Fatal("windows containment")
	}
}
