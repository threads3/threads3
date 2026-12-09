package coding_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/threads3/threads3/backend"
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

type failOneWriteBackend struct {
	backend.Backend
	fail string
	err  error
}

func (b failOneWriteBackend) Write(ctx context.Context, p string, data []byte) error {
	if p == b.fail {
		return b.err
	}
	return b.Backend.Write(ctx, p, data)
}

func (b failOneWriteBackend) IsSymlink(ctx context.Context, p string) (bool, error) {
	probe, ok := b.Backend.(interface {
		IsSymlink(context.Context, string) (bool, error)
	})
	if !ok {
		return false, backend.ErrUnsupported
	}
	return probe.IsSymlink(ctx, p)
}

func TestApplyPatchRejectsSymlinkDeleteBecauseRollbackCannotRestore(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX symlinks")
	}
	root := t.TempDir()
	target := filepath.Join(root, "target.txt")
	link := filepath.Join(root, "link.txt")
	blocked := filepath.Join(root, "blocked.txt")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("target.txt", link); err != nil {
		t.Fatal(err)
	}
	ctx := tool.WithCall(context.Background(), tool.Call{Workdir: root})
	injected := errors.New("injected write failure")
	w := failOneWriteBackend{Backend: coding.Workspace(), fail: filepath.ToSlash(blocked), err: injected}
	ops, err := coding.ParsePatch("*** Begin Patch\n*** Delete File: " + filepath.ToSlash(link) + "\n*** Add File: " + filepath.ToSlash(blocked) + "\n+blocked\n*** End Patch")
	if err != nil {
		t.Fatal(err)
	}
	_, err = patchapply.Apply(ctx, w, ops, func(p string) string { return p }, nil)
	if err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("symlink delete error: %v", err)
	}
	st, statErr := os.Lstat(link)
	if statErr != nil {
		t.Fatalf("symlink missing after rejected patch: %v", statErr)
	}
	if st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink was replaced by a regular file")
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != "keep" {
		t.Fatalf("target changed: %q, %v", data, readErr)
	}
}

func TestApplyPatchRejectsDanglingSymlinkTargetBecauseRollbackCannotRestore(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX symlinks")
	}
	root := t.TempDir()
	link := filepath.Join(root, "link.txt")
	blocked := filepath.Join(root, "blocked.txt")
	if err := os.Symlink("missing-target", link); err != nil {
		t.Fatal(err)
	}
	ctx := tool.WithCall(context.Background(), tool.Call{Workdir: root})
	injected := errors.New("injected write failure")
	w := failOneWriteBackend{Backend: coding.Workspace(), fail: filepath.ToSlash(blocked), err: injected}
	ops, err := coding.ParsePatch("*** Begin Patch\n*** Add File: " + filepath.ToSlash(link) + "\n+new\n*** Add File: " + filepath.ToSlash(blocked) + "\n+blocked\n*** End Patch")
	if err != nil {
		t.Fatal(err)
	}
	_, err = patchapply.Apply(ctx, w, ops, func(p string) string { return p }, nil)
	if err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("dangling symlink target error: %v", err)
	}
	st, statErr := os.Lstat(link)
	if statErr != nil {
		t.Fatalf("symlink missing after rejected patch: %v", statErr)
	}
	if st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink was replaced by a regular file")
	}
}

func TestApplyPatchRejectsSymlinkUpdateAndMoveDestination(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX symlinks")
	}
	t.Run("update through a link", func(t *testing.T) {
		root := t.TempDir()
		target := filepath.Join(root, "target.txt")
		link := filepath.Join(root, "link.txt")
		if err := os.WriteFile(target, []byte("keep\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("target.txt", link); err != nil {
			t.Fatal(err)
		}
		ops, err := coding.ParsePatch("*** Begin Patch\n*** Update File: " + filepath.ToSlash(link) + "\n-keep\n+changed\n*** End Patch")
		if err != nil {
			t.Fatal(err)
		}
		ctx := tool.WithCall(context.Background(), tool.Call{Workdir: root})
		_, err = patchapply.Apply(ctx, coding.Workspace(), ops, func(p string) string { return p }, nil)
		if err == nil || !strings.Contains(err.Error(), "symbolic link") {
			t.Fatalf("symlink update error: %v", err)
		}
		if data, readErr := os.ReadFile(target); readErr != nil || string(data) != "keep\n" {
			t.Fatalf("target changed: %q, %v", data, readErr)
		}
	})
	t.Run("move onto a dangling link", func(t *testing.T) {
		root := t.TempDir()
		source := filepath.Join(root, "source.txt")
		link := filepath.Join(root, "link.txt")
		if err := os.WriteFile(source, []byte("keep\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("missing-target", link); err != nil {
			t.Fatal(err)
		}
		ops, err := coding.ParsePatch("*** Begin Patch\n*** Update File: " + filepath.ToSlash(source) + "\n*** Move to: " + filepath.ToSlash(link) + "\n*** End Patch")
		if err != nil {
			t.Fatal(err)
		}
		ctx := tool.WithCall(context.Background(), tool.Call{Workdir: root})
		_, err = patchapply.Apply(ctx, coding.Workspace(), ops, func(p string) string { return p }, nil)
		if err == nil || !strings.Contains(err.Error(), "symbolic link") {
			t.Fatalf("symlink move destination error: %v", err)
		}
		if data, readErr := os.ReadFile(source); readErr != nil || string(data) != "keep\n" {
			t.Fatalf("source changed: %q, %v", data, readErr)
		}
		if st, statErr := os.Lstat(link); statErr != nil || st.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("link changed: %v, %v", st, statErr)
		}
	})
}
