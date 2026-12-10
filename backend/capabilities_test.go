package backend_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/tools/coding"
)

var ctx = context.Background()

// Clean preserves spaces inside the first and last path elements. Those
// spaces are legal filename characters; trimming them would make a sandbox
// or permission check act on a different directory than the one named.
func TestCleanPreservesMeaningfulSpaces(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows canonicalizes insignificant trailing spaces")
	}
	if got := backend.Clean("/tmp/dir /file "); got != "/tmp/dir /file " {
		t.Fatalf("Clean() = %q", got)
	}
	if got := backend.Clean(" /leading"); got != "/ /leading" {
		t.Fatalf("Clean() = %q", got)
	}
}

// A window read renders exactly like reading the whole file.
func TestReadLinesMatchesFormatRead(t *testing.T) {
	long := strings.Repeat("x", 5000)
	for _, content := range []string{"", "one", "one\n", "a\nb\nc", "a\n\nb\n\n", long + "\nshort\n" + long, strings.Repeat("line\n", 3000)} {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "f.txt"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		b := backend.Filesystem(root).(backend.LineReader)
		for _, w := range [][2]int{{0, 0}, {1, 1}, {2, 2}, {3, 10}, {2999, 5}, {5000, 1}} {
			off, lim := coding.ReadWindow(w[0], w[1])
			got, err := b.ReadLines(ctx, "/f.txt", off, lim)
			if err != nil {
				t.Fatal(err)
			}
			want := coding.FormatRead([]byte(content), "/f.txt", w[0], w[1])
			if have := coding.FormatLines(off, got.Lines, got.Total); fmt.Sprint(have) != fmt.Sprint(want) {
				t.Fatalf("content %.20q window %v:\nhave %.200v\nwant %.200v", content, w, have, want)
			}
		}
	}
}

func TestExecuteStreamsAndDoesNotWaitForBackgroundChildren(t *testing.T) {
	b := backend.LocalShell(t.TempDir(), sandbox.Spec{Mode: sandbox.ModeNone}).(backend.StreamExecutor)
	var mu sync.Mutex
	var chunks []string
	res, err := b.ExecuteStream(ctx, "echo one; sleep 0.2; echo two", time.Minute, func(p []byte) {
		mu.Lock()
		chunks = append(chunks, string(p))
		mu.Unlock()
	})
	if err != nil || res.Output != "one\ntwo\n" || len(chunks) < 2 || chunks[0] != "one\n" {
		t.Fatalf("%+v %v chunks %q", res, err, chunks)
	}
	start := time.Now()
	res, err = b.ExecuteStream(ctx, "sleep 30 & echo started", time.Minute, nil)
	if err != nil || !strings.Contains(res.Output, "started") || time.Since(start) > 10*time.Second {
		t.Fatalf("background child: %+v %v after %s", res, err, time.Since(start))
	}
	res, _ = b.ExecuteStream(ctx, "echo before; sleep 30", 300*time.Millisecond, nil)
	if !res.TimedOut || res.Output != "before\n" {
		t.Fatalf("timeout keeps the output: %+v", res)
	}
}

func TestWriteAndReadFilesInParallel(t *testing.T) {
	b := backend.Filesystem(t.TempDir())
	files := map[string][]byte{}
	for i := range 20 {
		files[fmt.Sprintf("/d/f%02d.txt", i)] = []byte(fmt.Sprint(i))
	}
	if err := backend.WriteFiles(ctx, b, files); err != nil {
		t.Fatal(err)
	}
	paths := append(slices.Sorted(func(yield func(string) bool) {
		for p := range files {
			if !yield(p) {
				return
			}
		}
	}), "/missing")
	got, err := backend.ReadFiles(ctx, b, paths)
	if err != nil || len(got) != 20 || string(got["/d/f07.txt"]) != "7" {
		t.Fatalf("%d files %v", len(got), err)
	}
}
