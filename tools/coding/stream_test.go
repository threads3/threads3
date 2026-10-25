package coding

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

type collector struct {
	mu     sync.Mutex
	events []map[string]any
	times  []time.Time
}

func (c *collector) emit(typ string, data any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if typ != schema.EventToolOutput {
		return
	}
	c.events = append(c.events, data.(map[string]any))
	c.times = append(c.times, time.Now())
}

func (c *collector) text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var b strings.Builder
	for _, e := range c.events {
		b.WriteString(e["chunk"].(string))
	}
	return b.String()
}

func runBash(t *testing.T, cmd string, emit func(string, any)) (string, bool) {
	t.Helper()
	c := call(t.TempDir(), in(map[string]any{"command": cmd}))
	c.CallID = "call_1"
	c.Emit = emit
	res, err := get("bash").Execute(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, bl := range res.Content {
		b.WriteString(bl.Text)
	}
	return b.String(), res.IsError
}

func TestLiveOutputArrivesWhileTheCommandRuns(t *testing.T) {
	col := &collector{}
	start := time.Now()
	var doneAt time.Time
	out, _ := func() (string, bool) {
		o, e := runBash(t, `for i in 1 2 3 4 5; do echo "line $i"; sleep 0.3; done`, col.emit)
		doneAt = time.Now()
		return o, e
	}()
	col.mu.Lock()
	n := len(col.events)
	early := 0
	for _, ts := range col.times {
		if ts.Before(doneAt.Add(-200 * time.Millisecond)) {
			early++
		}
	}
	col.mu.Unlock()
	if n < 2 || early < 2 {
		t.Fatalf("events=%d early=%d (call took %s)", n, early, doneAt.Sub(start))
	}
	got := col.text()
	if !strings.HasPrefix(out, got) || !strings.Contains(got, "line 1") {
		t.Fatalf("the streamed text must be a prefix of the final output:\nstreamed %q\nfinal %q", got, out)
	}
	seq := 0
	for _, e := range col.events {
		if e["call_id"] != "call_1" || e["seq"].(int) != seq+1 {
			t.Fatalf("event %v after seq %d", e, seq)
		}
		seq++
	}
}

func TestFastCommandsEmitAtMostOneEvent(t *testing.T) {
	col := &collector{}
	runBash(t, "echo hello", col.emit)
	time.Sleep(600 * time.Millisecond) // a late throttle timer must not fire after the call
	if len(col.events) > 1 {
		t.Fatalf("events: %v", col.events)
	}
}

func TestOutputCapAfter256KiB(t *testing.T) {
	col := &collector{}
	out, _ := runBash(t, `head -c 400000 /dev/zero | tr '\0' 'x'; echo`, col.emit)
	col.mu.Lock()
	defer col.mu.Unlock()
	total := 0
	truncated := 0
	for _, e := range col.events {
		total += len(e["chunk"].(string))
		if e["truncated"] == true {
			truncated++
		}
	}
	if total != 256<<10 || truncated != 1 || col.events[len(col.events)-1]["truncated"] != true {
		t.Fatalf("streamed %d bytes, %d truncated events (%d events)", total, truncated, len(col.events))
	}
	if !strings.Contains(out, "[exit code: 0]") {
		t.Fatalf("the result is unaffected by the cap: %q", out[len(out)-60:])
	}
}

func TestChunksSplitOnRuneBoundaries(t *testing.T) {
	col := &collector{}
	// 6000 three-byte runes written in one burst: several chunks, none cut inside a rune
	runBash(t, `python3 -c "import sys; sys.stdout.write('汉'*6000)"`, col.emit)
	col.mu.Lock()
	defer col.mu.Unlock()
	if len(col.events) < 2 {
		t.Skipf("only %d events (python3 missing?)", len(col.events))
	}
	for _, e := range col.events {
		c := e["chunk"].(string)
		if strings.ContainsRune(c, '\uFFFD') || len(c)%3 != 0 {
			t.Fatalf("a chunk was split inside a rune: %d bytes", len(c))
		}
	}
}

func TestWriterSplitsOnBoundariesUnit(t *testing.T) {
	var got []string
	w := newStreamWriter("c", func(_ string, d any) { got = append(got, d.(map[string]any)["chunk"].(string)) })
	defer w.close()
	big := strings.Repeat("汉", streamFlushBytes) // 12 KiB of 3-byte runes
	w.Write([]byte(big[:len(big)-1]))            // ends mid-rune
	for _, g := range got {
		if len(g)%3 != 0 {
			t.Fatalf("chunk %d bytes", len(g))
		}
	}
	w.Write([]byte(big[len(big)-1:]))
	joined := strings.Join(got, "")
	if len(joined)%3 != 0 || !strings.HasPrefix(big, joined) {
		t.Fatalf("joined %d bytes", len(joined))
	}
}

func TestFinalResultIsIdenticalWithAndWithoutStreaming(t *testing.T) {
	cmds := []string{
		`for i in 1 2 3; do echo "out $i"; echo "err $i" >&2; done`,
		`head -c 150000 /dev/zero | tr '\0' 'y'; echo; exit 3`, // beyond maxOutBytes: truncation
		`printf '汉字\n'`,
	}
	for _, cmd := range cmds {
		plain, e1 := runBash(t, cmd, nil)
		col := &collector{}
		streamed, e2 := runBash(t, cmd, col.emit)
		if plain != streamed || e1 != e2 {
			t.Fatalf("results differ for %q:\n%q\n%q", cmd, plain[:min(len(plain), 80)], streamed[:min(len(streamed), 80)])
		}
	}
}

func TestConcurrentCallsEmitSafely(t *testing.T) {
	col := &collector{}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runBash(t, `for i in 1 2 3; do echo line; sleep 0.25; done`, col.emit)
		}()
	}
	wg.Wait()
}

var _ = tool.Call{}
