package coding_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/threads3/threads3/internal/patchapply"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
)

func TestApplyPatchWritableNonListableDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX directory permission bits")
	}
	root := t.TempDir()
	sealed := filepath.Join(root, "sealed")
	if err := os.Mkdir(sealed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(sealed, 0o300); err != nil { // write+execute, no read
		t.Fatal(err)
	}
	defer os.Chmod(sealed, 0o755)

	ctx := tool.WithCall(context.Background(), tool.Call{Workdir: root})
	w := coding.WorkspaceWith(coding.Mount{Prefix: "/task/", Backend: &coding.MemoryBackend{}})
	if _, err := w.List(ctx, sealed, false); err == nil {
		t.Skip("test process can list despite the permission bits")
	}

	target := filepath.ToSlash(filepath.Join(sealed, "new.txt"))
	ops, err := coding.ParsePatch("*** Begin Patch\n*** Add File: " + target + "\n+hello\n*** End Patch")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := patchapply.Apply(ctx, w, ops, func(p string) string { return p }, nil); err != nil {
		t.Fatalf("apply_patch in writable non-listable directory: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(sealed, "new.txt")); err != nil || string(data) != "hello\n" {
		t.Fatalf("created file = %q, %v", data, err)
	}
}
