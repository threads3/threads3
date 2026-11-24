// Custom file backend: where a deep agent's file tools (read_file,
// write_file, edit_file, ls, glob, grep) keep files is a backend.Backend —
// here a versioned in-memory store that keeps every revision, the shape
// of an S3 bucket with versioning or a database table. Its test runs the
// exported contract suite (backend/backendtest) that every backend must
// pass. Fake model by default; -live uses a real provider.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/cookbook/internal/demo"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
)

// versioned keeps every revision of every file; reads see the latest.
type versioned struct {
	mu    sync.Mutex
	files map[string][][]byte // path → revisions, oldest first
	mod   map[string]time.Time
}

func newVersioned() *versioned {
	return &versioned{files: map[string][][]byte{}, mod: map[string]time.Time{}}
}

func (v *versioned) Read(_ context.Context, p string) ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	revs := v.files[p]
	if len(revs) == 0 {
		return nil, fs.ErrNotExist
	}
	return slices.Clone(revs[len(revs)-1]), nil
}

func (v *versioned) Write(_ context.Context, p string, data []byte) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.files[p] = append(v.files[p], slices.Clone(data))
	v.mod[p] = time.Now()
	return nil
}

func (v *versioned) Delete(_ context.Context, p string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	for k := range v.files {
		if backend.Under(k, p) {
			delete(v.files, k)
			delete(v.mod, k)
		}
	}
	return nil
}

func (v *versioned) List(_ context.Context, dir string, recursive bool) ([]backend.FileInfo, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var files []backend.FileInfo
	for k, revs := range v.files {
		if k != dir && backend.Under(k, dir) {
			files = append(files, backend.FileInfo{Path: k, Size: int64(len(revs[len(revs)-1])), ModTime: v.mod[k]})
		}
	}
	if !recursive {
		return backend.Children(files, dir), nil
	}
	slices.SortFunc(files, func(a, b backend.FileInfo) int { return strings.Compare(a.Path, b.Path) })
	return files, nil
}

// Revisions is what the versioned store adds: every version of a file.
func (v *versioned) Revisions(p string) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.files[p])
}

func run(ctx context.Context, live bool, out io.Writer) error {
	store := newVersioned()
	m := demo.Model(live,
		fake.Call("write_file", map[string]any{"file_path": "/plan.md", "content": "1. draft\n"}),
		fake.Call("edit_file", map[string]any{"file_path": "/plan.md", "old_string": "1. draft", "new_string": "1. draft\n2. review"}),
		fake.Reply("The plan is in /plan.md."))
	a, err := deep.New(m, deep.InMemory(), deep.WithBackend(store),
		deep.WithSystemPrompt("Keep your plan in /plan.md."))
	if err != nil {
		return err
	}
	defer a.Close()
	answer, err := a.Run(ctx, "Plan the release")
	if err != nil {
		return err
	}
	latest, _ := store.Read(ctx, "/plan.md")
	fmt.Fprintln(out, answer)
	fmt.Fprintf(out, "/plan.md has %d revisions; latest:\n%s", store.Revisions("/plan.md"), latest)
	return nil
}

func main() {
	live := flag.Bool("live", false, "use a real provider")
	flag.Parse()
	if err := run(context.Background(), *live, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
