package deep

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/tool"
)

// patchTestBackend is a minimal virtual filesystem whose writes and deletes
// can be failed selectively. It exists to exercise apply_patch rollback
// without depending on the failure behavior of any one real backend.
type patchTestBackend struct {
	files      map[string][]byte
	writeHook  func(ctx context.Context, path string, data []byte)
	failWrite  func(path string, data []byte) error
	failDelete func(path string) error
}

func (b *patchTestBackend) Read(_ context.Context, p string) ([]byte, error) {
	data, ok := b.files[p]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return append([]byte(nil), data...), nil
}

func (b *patchTestBackend) Write(ctx context.Context, p string, data []byte) error {
	if b.writeHook != nil {
		b.writeHook(ctx, p, data)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.failWrite != nil {
		if err := b.failWrite(p, data); err != nil {
			return err
		}
	}
	b.files[p] = append([]byte(nil), data...)
	return nil
}

func (b *patchTestBackend) Delete(_ context.Context, p string) error {
	if b.failDelete != nil {
		if err := b.failDelete(p); err != nil {
			return err
		}
	}
	for path := range b.files {
		if path == p || strings.HasPrefix(path, strings.TrimSuffix(p, "/")+"/") {
			delete(b.files, path)
		}
	}
	return nil
}

func (b *patchTestBackend) List(_ context.Context, dir string, recursive bool) ([]FileInfo, error) {
	var files []FileInfo
	for p, data := range b.files {
		if under(p, dir) {
			files = append(files, FileInfo{Path: p, Size: int64(len(data))})
		}
	}
	if recursive {
		return files, nil
	}
	return backend.Children(files, dir), nil
}

func applyPatchTool(t *testing.T, b Backend) tool.Tool {
	t.Helper()
	mw := Filesystem(FilesystemConfig{Backend: b, Tools: []string{ToolApplyPatch}, OffloadTokens: -1})
	f, ok := mw.(*filesystem)
	if !ok {
		t.Fatalf("filesystem middleware = %T", mw)
	}
	for _, tt := range f.Tools() {
		if tt.Spec().Name == ToolApplyPatch {
			return tt
		}
	}
	t.Fatal("apply_patch not registered")
	return nil
}

func runPatch(t *testing.T, tt tool.Tool, patch string) tool.Result {
	t.Helper()
	return runPatchContext(t, context.Background(), tt, patch)
}

func runPatchContext(t *testing.T, ctx context.Context, tt tool.Tool, patch string) tool.Result {
	t.Helper()
	input, err := json.Marshal(map[string]string{"patch": patch})
	if err != nil {
		t.Fatal(err)
	}
	res, err := tt.Execute(ctx, tool.Call{Input: input})
	if err != nil {
		t.Fatalf("apply_patch execute: %v", err)
	}
	return res
}

func resultText(res tool.Result) string {
	if len(res.Content) == 0 {
		return ""
	}
	return res.Content[0].Text
}

func TestApplyPatchRollsBackOperationalFailure(t *testing.T) {
	injected := errors.New("injected write failure")
	backend := &patchTestBackend{
		files: map[string][]byte{
			"/a.txt":    []byte("original A\n"),
			"/old.txt":  []byte("old\n"),
			"/gone.txt": []byte("restore me\n"),
		},
	}
	backend.failWrite = func(p string, _ []byte) error {
		if p == "/fail.txt" {
			// Model a backend whose write reports an error after replacing only
			// part of the destination. Rollback must include this failed write.
			backend.files[p] = []byte("partial replacement")
			return injected
		}
		return nil
	}
	tt := applyPatchTool(t, backend)
	res := runPatch(t, tt, `*** Begin Patch
*** Update File: a.txt
-original A
+changed A
*** Update File: old.txt
*** Move to: renamed.txt
-old
+renamed
*** Add File: added.txt
+added
*** Delete File: gone.txt
*** Add File: fail.txt
+fail
*** End Patch`)
	text := resultText(res)
	if !res.IsError || !strings.Contains(text, "rolled back the whole patch") || !strings.Contains(text, injected.Error()) {
		t.Fatalf("apply_patch result: error=%v text=%q", res.IsError, text)
	}
	want := map[string][]byte{
		"/a.txt":    []byte("original A\n"),
		"/old.txt":  []byte("old\n"),
		"/gone.txt": []byte("restore me\n"),
	}
	if len(backend.files) != len(want) {
		t.Fatalf("files after rollback = %#v, want %#v", backend.files, want)
	}
	for p, content := range want {
		if string(backend.files[p]) != string(content) {
			t.Errorf("%s after rollback = %q, want %q", p, backend.files[p], content)
		}
	}
}

func TestApplyPatchRejectsResolvedDuplicatePaths(t *testing.T) {
	backend := &patchTestBackend{files: map[string][]byte{}}
	tt := applyPatchTool(t, backend)
	res := runPatch(t, tt, `*** Begin Patch
*** Add File: a.txt
+one
*** Add File: ./a.txt
+two
*** End Patch`)
	text := resultText(res)
	if !res.IsError || !strings.Contains(text, "both resolve") {
		t.Fatalf("apply_patch duplicate result: error=%v text=%q", res.IsError, text)
	}
	if len(backend.files) != 0 {
		t.Fatalf("duplicate alias wrote files: %#v", backend.files)
	}
}

func TestApplyPatchRollbackSurvivesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backend := &patchTestBackend{
		files: map[string][]byte{"/a.txt": []byte("original A\n")},
	}
	backend.failWrite = func(p string, data []byte) error {
		if p == "/a.txt" && string(data) == "changed A\n" {
			// Cancel after the first successful write. The next write observes
			// the cancelled caller context, while rollback must use a detached one.
			cancel()
		}
		return nil
	}
	tt := applyPatchTool(t, backend)
	res := runPatchContext(t, ctx, tt, `*** Begin Patch
*** Update File: a.txt
-original A
+changed A
*** Add File: new.txt
+new
*** End Patch`)
	text := resultText(res)
	if !res.IsError || !strings.Contains(text, context.Canceled.Error()) || !strings.Contains(text, "rolled back the whole patch") {
		t.Fatalf("apply_patch cancellation result: error=%v text=%q", res.IsError, text)
	}
	if got := string(backend.files["/a.txt"]); got != "original A\n" {
		t.Fatalf("file after cancellation rollback = %q, want original", got)
	}
	if _, ok := backend.files["/new.txt"]; ok {
		t.Fatalf("new file survived cancellation rollback: %#v", backend.files)
	}
}

func TestApplyPatchRollsBackFailedDelete(t *testing.T) {
	injected := errors.New("injected delete failure")
	backend := &patchTestBackend{
		files: map[string][]byte{
			"/a.txt":      []byte("original A\n"),
			"/victim.txt": []byte("victim\n"),
		},
	}
	backend.failDelete = func(p string) error {
		if p == "/victim.txt" {
			// Model an outcome-unknown delete: the backend removed the file but
			// still reported failure, so rollback must not skip this operation.
			delete(backend.files, p)
			return injected
		}
		return nil
	}
	tt := applyPatchTool(t, backend)
	res := runPatch(t, tt, `*** Begin Patch
*** Update File: a.txt
-original A
+changed A
*** Delete File: victim.txt
*** End Patch`)
	text := resultText(res)
	if !res.IsError || !strings.Contains(text, "delete /victim.txt") || !strings.Contains(text, injected.Error()) || !strings.Contains(text, "rolled back the whole patch") {
		t.Fatalf("apply_patch delete result: error=%v text=%q", res.IsError, text)
	}
	if got := string(backend.files["/a.txt"]); got != "original A\n" {
		t.Fatalf("a.txt after delete rollback = %q, want original", got)
	}
	if got := string(backend.files["/victim.txt"]); got != "victim\n" {
		t.Fatalf("victim.txt after delete rollback = %q, want original", got)
	}
}

func TestApplyPatchReportsIncompleteRollback(t *testing.T) {
	injected := errors.New("injected write failure")
	restoreFailure := errors.New("injected rollback failure")
	var rollbackDeadline time.Time
	var rollbackHasDeadline bool
	backend := &patchTestBackend{
		files: map[string][]byte{"/a.txt": []byte("original A\n")},
		writeHook: func(ctx context.Context, p string, data []byte) {
			if p == "/a.txt" && string(data) == "original A\n" {
				rollbackDeadline, rollbackHasDeadline = ctx.Deadline()
			}
		},
		failWrite: func(p string, data []byte) error {
			switch {
			case p == "/fail.txt":
				return injected
			case p == "/a.txt" && string(data) == "original A\n":
				// The first write replaces the file successfully; only the
				// compensating write back to the original bytes fails.
				return restoreFailure
			default:
				return nil
			}
		},
	}
	tt := applyPatchTool(t, backend)
	res := runPatch(t, tt, `*** Begin Patch
*** Update File: a.txt
-original A
+changed A
*** Add File: fail.txt
+fail
*** End Patch`)
	text := resultText(res)
	for _, want := range []string{"rollback incomplete", injected.Error(), restoreFailure.Error()} {
		if !res.IsError || !strings.Contains(text, want) {
			t.Fatalf("apply_patch result missing %q: error=%v text=%q", want, res.IsError, text)
		}
	}
	if got := string(backend.files["/a.txt"]); got != "changed A\n" {
		t.Fatalf("file after failed rollback = %q, want changed content", got)
	}
	if !rollbackHasDeadline {
		t.Fatal("rollback write context has no deadline")
	}
	if until := time.Until(rollbackDeadline); until <= 0 || until > 2*time.Minute {
		t.Fatalf("rollback deadline in %v, want within 2m", until)
	}
}

func TestApplyPatchRejectsDirectoryTargetsBeforeWriting(t *testing.T) {
	backend := &patchTestBackend{files: map[string][]byte{
		"/a.txt":        []byte("original A\n"),
		"/dir/keep.txt": []byte("keep\n"),
	}}
	tt := applyPatchTool(t, backend)
	res := runPatch(t, tt, `*** Begin Patch
*** Update File: a.txt
-original A
+changed A
*** Add File: dir
+must not replace a directory
*** End Patch`)
	text := resultText(res)
	if !res.IsError || !strings.Contains(text, "is a directory") || !strings.Contains(text, "nothing was changed") {
		t.Fatalf("apply_patch directory result: error=%v text=%q", res.IsError, text)
	}
	if got := string(backend.files["/a.txt"]); got != "original A\n" {
		t.Fatalf("a.txt changed before directory validation: %q", got)
	}
	if got := string(backend.files["/dir/keep.txt"]); got != "keep\n" {
		t.Fatalf("directory contents changed: %q", got)
	}

	res = runPatch(t, tt, `*** Begin Patch
*** Add File: /
+must not replace the root
*** End Patch`)
	if text := resultText(res); !res.IsError || !strings.Contains(text, "is a directory") {
		t.Fatalf("apply_patch root directory result: error=%v text=%q", res.IsError, text)
	}
	if len(backend.files) != 2 {
		t.Fatalf("root patch changed files: %#v", backend.files)
	}
}
