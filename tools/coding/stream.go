package coding

import (
	"bytes"
	"fmt"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/threads3/framework/internal/clip"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Live output limits.
const (
	streamFlushBytes = 4 << 10
	streamFlushEvery = 400 * time.Millisecond
	streamChunkMax   = 16 << 10
	streamCapBytes   = 256 << 10
)

// streamWriter collects a command's combined output (the tool result is built
// from it) and feeds a throttled live view through emit as tool.output events.
type streamWriter struct {
	callID string
	emit   func(eventType string, data any)

	mu      sync.Mutex
	all     bytes.Buffer
	pending []byte
	last    time.Time
	timer   *time.Timer
	seq     int
	sent    int
	capped  bool
	closed  bool
}

func newStreamWriter(callID string, emit func(string, any)) *streamWriter {
	return &streamWriter{callID: callID, emit: emit, last: time.Now()}
}

func (w *streamWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.all.String()
}

func (w *streamWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.all.Write(p)
	if w.emit == nil || w.capped || w.closed {
		return len(p), nil
	}
	w.pending = append(w.pending, p...)
	if len(w.pending) >= streamFlushBytes || time.Since(w.last) >= streamFlushEvery {
		w.flushLocked()
	} else if w.timer == nil {
		w.timer = time.AfterFunc(streamFlushEvery-time.Since(w.last), w.onTimer)
	}
	return len(p), nil
}

func (w *streamWriter) onTimer() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.timer = nil
	if !w.closed && !w.capped {
		w.flushLocked()
	}
}

// flushLocked emits the pending bytes in chunks that end on UTF-8 boundaries
// (an incomplete trailing rune waits for its remaining bytes).
func (w *streamWriter) flushLocked() {
	for len(w.pending) > 0 {
		n := len(w.pending)
		if n > streamChunkMax {
			n = streamChunkMax
		}
		if room := streamCapBytes - w.sent; n > room {
			n = room
		}
		n = completeRunes(w.pending, n)
		if n == 0 {
			break
		}
		w.send(string(w.pending[:n]), false)
		w.sent += n
		w.pending = w.pending[n:]
		if w.sent >= streamCapBytes {
			w.capped = true
			w.pending = nil
			w.send("", true)
			return
		}
	}
	w.last = time.Now()
}

// completeRunes shortens n so p[:n] does not end inside a rune (unless p
// itself ends there mid-rune and n == len(p), which waits for more bytes).
func completeRunes(p []byte, n int) int {
	if n >= len(p) {
		// the whole buffer: hold back an incomplete trailing rune
		for i := 1; i <= utf8.UTFMax && i <= len(p); i++ {
			if utf8.RuneStart(p[len(p)-i]) {
				if !utf8.FullRune(p[len(p)-i:]) {
					return len(p) - i
				}
				break
			}
		}
		return len(p)
	}
	for n > 0 && !utf8.RuneStart(p[n]) {
		n--
	}
	return n
}

func (w *streamWriter) send(chunk string, truncated bool) {
	w.seq++
	d := map[string]any{"call_id": w.callID, "seq": w.seq, "chunk": chunk}
	if truncated {
		d["truncated"] = true
	}
	w.emit(schema.EventToolOutput, d)
}

// close stops the throttle timer; nothing is flushed — the tool result covers
// whatever was still pending.
func (w *streamWriter) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

// OutputStream is the live tool.output writer of foreground bash, for
// executors that run commands elsewhere (remote sandboxes).
type OutputStream struct{ w *streamWriter }

// NewOutputStream streams chunks as tool.output events of callID.
func NewOutputStream(callID string, emit func(eventType string, data any)) *OutputStream {
	return &OutputStream{w: newStreamWriter(callID, emit)}
}

func (o *OutputStream) Write(p []byte) (int, error) { return o.w.Write(p) }

// String is everything written so far.
func (o *OutputStream) String() string { return o.w.String() }

// Close stops the throttle timer.
func (o *OutputStream) Close() { o.w.close() }

// BashResult renders bash's result exactly like the local tool: output
// capped to the same size (head + tail), then the exit code or timeout.
func BashResult(output string, exitCode int, timedOut bool, timeout time.Duration) tool.Result {
	if len(output) > maxOutBytes {
		half := maxOutBytes / 2
		output = clip.Bytes(output, half) +
			fmt.Sprintf("\n... [%d bytes truncated] ...\n", len(output)-maxOutBytes) +
			clip.Tail(output, half)
	}
	if timedOut {
		return tool.TextResult(fmt.Sprintf("%s\n[timed out after %s]", output, timeout), true)
	}
	return text(fmt.Sprintf("%s\n[exit code: %d]", output, exitCode))
}

// Bash timeouts (seconds-based, as the tool accepts them).
const (
	BashDefaultTimeout = bashDefaultTimeout
	BashMaxTimeout     = bashMaxTimeout
)
