// Package backendtest is the contract suite every backend.Backend must
// pass — the file store behind deep's file tools. Run it from the
// implementation's tests:
//
//	func TestContract(t *testing.T) {
//		backendtest.Run(t, func(t *testing.T) backend.Backend { return mybackend.New(t.TempDir()) })
//	}
//
// The optional capabilities are checked when the backend has them:
// Executor (a POSIX shell is assumed) and Grepper.
package backendtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/threads3/backend"
)

// Run checks the backends made by fresh (one per subtest, empty) against
// the Backend contract.
func Run(t *testing.T, fresh func(t *testing.T) backend.Backend) {
	ctx := context.Background()
	t.Run("missing", func(t *testing.T) {
		b := fresh(t)
		if _, err := b.Read(ctx, "/missing.md"); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Read of a missing file: %v, want fs.ErrNotExist", err)
		}
		if err := b.Delete(ctx, "/missing.md"); err != nil && !errors.Is(err, backend.ErrUnsupported) {
			t.Fatalf("Delete of a missing file: %v, want nil", err)
		}
		if got, err := b.List(ctx, "/nowhere", false); err != nil && !errors.Is(err, fs.ErrNotExist) || len(got) > 0 {
			t.Fatalf("List of a missing directory: %v %v", Paths(got), err)
		}
	})
	t.Run("write_read", func(t *testing.T) {
		b := fresh(t)
		files := map[string][]byte{
			"/a.md":                {'A'},
			"/deep/er/nested.txt":  []byte("parents are implied"),
			"/empty":               {},
			"/bin.dat":             {0, 1, 2, 0xff, '\n', 0},
			"/with space/ünï.md":   []byte("名字"),
			"/dir/overwritten.txt": []byte("first version, longer than the second"),
		}
		for p, c := range files {
			if err := b.Write(ctx, p, c); err != nil {
				t.Fatalf("Write %s: %v", p, err)
			}
		}
		files["/dir/overwritten.txt"] = []byte("second")
		if err := b.Write(ctx, "/dir/overwritten.txt", files["/dir/overwritten.txt"]); err != nil {
			t.Fatal(err)
		}
		for p, want := range files {
			got, err := b.Read(ctx, p)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("Read %s = %q, %v; want %q", p, got, err, want)
			}
		}
	})
	t.Run("list", func(t *testing.T) {
		b := fresh(t)
		write(t, b, "/a.md", "/dir/b.md", "/dir/sub/c.md", "/dir/sub/d.md", "/z/e.md")
		expect(t, b, "/", false, "/a.md", "/dir/", "/z/")
		expect(t, b, "/dir", false, "/dir/b.md", "/dir/sub/")
		expect(t, b, "/dir", true, "/dir/b.md", "/dir/sub/c.md", "/dir/sub/d.md")
		expect(t, b, "/", true, "/a.md", "/dir/b.md", "/dir/sub/c.md", "/dir/sub/d.md", "/z/e.md")
		got, err := b.List(ctx, "/dir/sub", false)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range got {
			if f.Path == "/dir/sub/c.md" && f.Size != int64(len("/dir/sub/c.md")) {
				t.Fatalf("size of %s = %d, want %d", f.Path, f.Size, len(f.Path))
			}
		}
	})
	t.Run("delete", func(t *testing.T) {
		b := fresh(t)
		write(t, b, "/a.md", "/dir/b.md", "/dir/sub/c.md", "/dirt.md")
		if err := b.Delete(ctx, "/a.md"); errors.Is(err, backend.ErrUnsupported) {
			t.Skip("Delete unsupported")
		} else if err != nil {
			t.Fatal(err)
		}
		if _, err := b.Read(ctx, "/a.md"); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Read after Delete: %v", err)
		}
		if err := b.Delete(ctx, "/dir"); err != nil {
			t.Fatalf("Delete of a directory: %v", err)
		}
		// "/dirt.md" shares the prefix "/dir" but is not under it
		expect(t, b, "/", true, "/dirt.md")
	})
	t.Run("concurrent", func(t *testing.T) {
		b := fresh(t)
		var wg sync.WaitGroup
		errs := make(chan error, 64)
		for i := range 16 {
			wg.Go(func() {
				p := fmt.Sprintf("/c/%d.txt", i)
				if err := b.Write(ctx, p, []byte(p)); err != nil {
					errs <- fmt.Errorf("write %s: %w", p, err)
				}
				// the same file from every goroutine: last write wins, none fails
				if err := b.Write(ctx, "/c/shared.txt", []byte(p)); err != nil {
					errs <- fmt.Errorf("concurrent Write of one file: %w", err)
				}
				if _, err := b.List(ctx, "/", true); err != nil {
					errs <- fmt.Errorf("listing during writes: %w", err)
				}
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		for i := range 16 {
			p := fmt.Sprintf("/c/%d.txt", i)
			if got, err := b.Read(ctx, p); err != nil || string(got) != p {
				t.Fatalf("Read %s = %q, %v", p, got, err)
			}
		}
		if got, err := b.Read(ctx, "/c/shared.txt"); err != nil || !strings.HasPrefix(string(got), "/c/") {
			t.Fatalf("shared file = %q, %v", got, err)
		}
		expect(t, b, "/c", false, append(names("/c/%d.txt", 16), "/c/shared.txt")...)
	})
	t.Run("executor", func(t *testing.T) {
		b := fresh(t)
		ex, ok := b.(backend.Executor)
		if !ok {
			t.Skip("not an Executor")
		}
		write(t, b, "/hello.txt")
		r, err := ex.Execute(ctx, "cat hello.txt && echo out && exit 3", 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if r.ExitCode != 3 || !strings.Contains(r.Output, "/hello.txt") || !strings.Contains(r.Output, "out") {
			t.Fatalf("Execute = %+v (want exit 3, the file in the working directory)", r)
		}
		r, err = ex.Execute(ctx, "sleep 30", 500*time.Millisecond)
		if err != nil || !r.TimedOut {
			t.Fatalf("timeout: %+v %v", r, err)
		}
	})
	t.Run("grep", func(t *testing.T) {
		b := fresh(t)
		g, ok := b.(backend.Grepper)
		if !ok {
			t.Skip("not a Grepper")
		}
		files := map[string]string{"/src/a.go": "package a\nfunc Hello() {}\n", "/src/b.txt": "hello there\n", "/other/c.go": "func Hello() {}\n"}
		for p, c := range files {
			if err := b.Write(ctx, p, []byte(c)); err != nil {
				t.Fatal(err)
			}
		}
		got, err := g.Grep(ctx, backend.GrepQuery{Pattern: "func Hel+o", Dir: "/src"})
		if errors.Is(err, backend.ErrUnsupported) {
			t.Skip("Grep unsupported")
		}
		if err != nil || len(got) != 1 || got[0].Path != "/src/a.go" || got[0].Line != 2 || !strings.Contains(got[0].Text, "Hello") {
			t.Fatalf("Grep = %+v, %v", got, err)
		}
		if got, err := g.Grep(ctx, backend.GrepQuery{Pattern: "ello", Dir: "/src", Glob: "*.txt"}); err != nil || len(got) != 1 || got[0].Path != "/src/b.txt" {
			t.Fatalf("Grep with Glob = %+v, %v", got, err)
		}
	})
}

// Paths renders a listing as paths, directories with a trailing "/".
func Paths(fs []backend.FileInfo) []string {
	out := make([]string, 0, len(fs))
	for _, f := range fs {
		p := f.Path
		if f.IsDir {
			p += "/"
		}
		out = append(out, p)
	}
	return out
}

// write writes each path with the path as its content.
func write(t *testing.T, b backend.Backend, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if err := b.Write(context.Background(), p, []byte(p)); err != nil {
			t.Fatalf("Write %s: %v", p, err)
		}
	}
}

func expect(t *testing.T, b backend.Backend, dir string, recursive bool, want ...string) {
	t.Helper()
	got, err := b.List(context.Background(), dir, recursive)
	if err != nil {
		t.Fatalf("List %s (recursive %v): %v", dir, recursive, err)
	}
	ps := Paths(got)
	slices.Sort(ps)
	slices.Sort(want)
	if !slices.Equal(ps, want) {
		t.Fatalf("List %s (recursive %v) = %v, want %v", dir, recursive, ps, want)
	}
}

func names(format string, n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = fmt.Sprintf(format, i)
	}
	return out
}
