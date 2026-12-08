package patchapply

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/tools/coding"
)

type blockingDeleteBackend struct{ deletes int }

func (b *blockingDeleteBackend) Read(context.Context, string) ([]byte, error) { return nil, nil }
func (b *blockingDeleteBackend) Write(context.Context, string, []byte) error  { return nil }
func (b *blockingDeleteBackend) Delete(ctx context.Context, _ string) error {
	b.deletes++
	<-ctx.Done()
	return ctx.Err()
}

func TestRollbackStopsRemainingRestoresAfterDeadline(t *testing.T) {
	b := &blockingDeleteBackend{}
	states := map[string]fileState{
		"/one": {},
		"/two": {},
	}
	applied := []coding.PatchChange{{Path: "/one", Delete: true}, {Path: "/two", Delete: true}}
	err := rollbackWithTimeout(context.Background(), b, states, applied, func(p string) string { return p }, 10*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "stop remaining restores") {
		t.Fatalf("rollback error: %v", err)
	}
	if b.deletes != 1 {
		t.Fatalf("delete calls after deadline = %d, want 1", b.deletes)
	}
}

type virtualFiles struct {
	files     map[string][]byte
	failWrite map[string]error
}

func (b *virtualFiles) Read(_ context.Context, p string) ([]byte, error) {
	data, ok := b.files[p]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return append([]byte(nil), data...), nil
}

func (b *virtualFiles) Write(_ context.Context, p string, data []byte) error {
	if err := b.failWrite[p]; err != nil {
		return err
	}
	b.files[p] = append([]byte(nil), data...)
	return nil
}

func (b *virtualFiles) Delete(_ context.Context, p string) error {
	for name := range b.files {
		if backend.Under(name, p) {
			delete(b.files, name)
		}
	}
	return nil
}

func (b *virtualFiles) List(_ context.Context, dir string, recursive bool) ([]backend.FileInfo, error) {
	var files []backend.FileInfo
	for name, data := range b.files {
		if backend.Under(name, dir) {
			files = append(files, backend.FileInfo{Path: name, Size: int64(len(data))})
		}
	}
	if recursive {
		return files, nil
	}
	return backend.Children(files, dir), nil
}

func TestApplyPatchRejectsMountedVirtualParent(t *testing.T) {
	injected := errors.New("injected write failure")
	mount := &virtualFiles{files: map[string][]byte{
		"/task/dir/keep.txt": []byte("keep\n"),
	}}
	def := &virtualFiles{files: map[string][]byte{}, failWrite: map[string]error{"/fail.txt": injected}}
	composite := backend.Composite(def, map[string]backend.Backend{"/task/": mount})
	ops, err := coding.ParsePatch(`*** Begin Patch
*** Add File: /task/dir
+must not replace a virtual directory
*** Add File: /fail.txt
+fail
*** End Patch`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Apply(context.Background(), composite, ops, func(p string) string { return p }, nil)
	if err == nil || !strings.Contains(err.Error(), "is a directory") {
		t.Fatalf("mounted virtual parent error: %v", err)
	}
	if got := string(mount.files["/task/dir/keep.txt"]); got != "keep\n" {
		t.Fatalf("mounted contents changed: %q", got)
	}
}

type probingVirtualFiles struct{ *virtualFiles }

func (b probingVirtualFiles) IsDirectory(context.Context, string) (bool, error) { return false, nil }

func TestApplyPatchRejectsVirtualParentOfNestedMount(t *testing.T) {
	injected := errors.New("injected write failure")
	mount := &virtualFiles{files: map[string][]byte{
		"/task/sub/keep.txt": []byte("keep\n"),
	}}
	def := &virtualFiles{files: map[string][]byte{}, failWrite: map[string]error{"/fail.txt": injected}}
	composite := backend.Composite(probingVirtualFiles{def}, map[string]backend.Backend{"/task/sub/": mount})
	ops, err := coding.ParsePatch(`*** Begin Patch
*** Add File: /task
+must not replace a virtual mount parent
*** Add File: /fail.txt
+fail
*** End Patch`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Apply(context.Background(), composite, ops, func(p string) string { return p }, nil)
	if err == nil || !strings.Contains(err.Error(), "is a directory") {
		t.Fatalf("nested mount parent error: %v", err)
	}
	if got := string(mount.files["/task/sub/keep.txt"]); got != "keep\n" {
		t.Fatalf("nested mount contents changed: %q", got)
	}
}
