package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/sqlite"
)

// capture runs fn with os.Stdout redirected.
func capture(t *testing.T, fn func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	fn()
	w.Close()
	os.Stdout = old
	b, _ := io.ReadAll(r)
	return string(b)
}

func TestInspectReadsAThreadFile(t *testing.T) {
	dir := t.TempDir()
	sv, err := sqlite.Open(filepath.Join(dir, "deep.db"))
	if err != nil {
		t.Fatal(err)
	}
	count := kernel.NewReducedChannel("count", kernel.Sum[int])
	r, err := kernel.New(count).
		AddNode("inc", func(context.Context, kernel.State) (*kernel.Command, error) { return kernel.Update(count.Set(2)), nil }).
		AddEdge(kernel.START, "inc").Compile(kernel.WithCheckpointer(sv))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Invoke(context.Background(), kernel.Thread("thread-a"), kernel.Values()); err != nil {
		t.Fatal(err)
	}
	sv.Close()

	if out := capture(t, func() { inspectCmd([]string{"threads"}, dir) }); strings.TrimSpace(out) != "thread-a" {
		t.Fatalf("threads: %q", out)
	}
	if out := capture(t, func() { inspectCmd([]string{"state", "thread-a"}, dir) }); !strings.Contains(out, `"count": 2`) {
		t.Fatalf("state: %s", out)
	}
	if out := capture(t, func() { inspectCmd([]string{"history", "thread-a"}, dir) }); strings.Count(out, "step") < 2 {
		t.Fatalf("history: %s", out)
	}
}
