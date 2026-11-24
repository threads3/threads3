package clip_test

import (
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/threads3/threads3/internal/clip"
)

func TestRunesEllipsisBytesTail(t *testing.T) {
	if got := clip.Runes("你好世界", 2); got != "你好" {
		t.Fatalf("Runes: %q", got)
	}
	if got := clip.Runes("hi", 5); got != "hi" {
		t.Fatalf("Runes short: %q", got)
	}
	if got := clip.Ellipsis("你好世界", 2); got != "你好…" {
		t.Fatalf("Ellipsis: %q", got)
	}
	if got := clip.Ellipsis("ok", 2); got != "ok" {
		t.Fatalf("Ellipsis exact: %q", got)
	}

	// Multi-byte UTF-8 boundary must never be split.
	b := clip.Bytes("你好世界", 5)
	if !utf8.ValidString(b) || b != "你" {
		t.Fatalf("Bytes: %q", b)
	}
	if got := clip.Bytes("abc", 10); got != "abc" {
		t.Fatalf("Bytes short: %q", got)
	}

	tail := clip.Tail("你好世界", 5)
	if !utf8.ValidString(tail) || tail != "界" {
		t.Fatalf("Tail: %q", tail)
	}
	if got := clip.Tail("abc", 10); got != "abc" {
		t.Fatalf("Tail short: %q", got)
	}
}

func TestWriterCapsAndIsConcurrentSafe(t *testing.T) {
	w := clip.NewWriter(10)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := w.Write([]byte("12345"))
			if err != nil || n != 5 {
				t.Errorf("Write = (%d, %v)", n, err)
			}
		}()
	}
	wg.Wait()
	if !w.Truncated() || len(w.String()) != 10 {
		t.Fatalf("Truncated=%v len=%d", w.Truncated(), len(w.String()))
	}
}
