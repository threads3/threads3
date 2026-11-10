// Package clip shortens strings without splitting UTF-8 sequences.
package clip

import (
	"bytes"
	"sync"
	"unicode/utf8"
)

// Runes keeps the first n runes of s.
func Runes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}

// Ellipsis keeps the first n runes of s and marks a cut with "…".
func Ellipsis(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "…"
}

// Bytes keeps at most n bytes of s, backing off to a rune boundary.
func Bytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// Tail keeps at most the last n bytes of s, starting at a rune boundary.
func Tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	start := len(s) - n
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

// Writer keeps the first max bytes written to it and discards the rest
// (never a short write); safe for concurrent use.
type Writer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
	cut bool
}

// NewWriter returns a Writer keeping at most max bytes.
func NewWriter(max int) *Writer { return &Writer{max: max} }

func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	room := w.max - w.buf.Len()
	if len(p) > room {
		w.cut = true
	}
	w.buf.Write(p[:max(0, min(room, len(p)))])
	return len(p), nil
}

// String returns what was kept.
func (w *Writer) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// Truncated reports whether anything was discarded.
func (w *Writer) Truncated() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.cut
}
