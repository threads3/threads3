package kernel

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"
)

func TestJoinArrays(t *testing.T) {
	for _, tc := range []struct {
		prefix string
		segs   []string // newest first
		want   string
	}{
		{`[1,2]`, []string{`[3]`}, `[1,2,3]`},
		{`[1, 2] `, []string{`[3,4]`}, `[1, 2,3,4]`}, // whitespace as PostgreSQL jsonb returns it
		{`[]`, []string{`[3]`}, `[3]`},
		{`[ ]`, []string{`[4]`, `[]`, `[3]`}, `[3,4]`},
		{`[1]`, []string{`[]`}, `[1]`},
		{`[1]`, []string{` [ 3 ] `, `[2]`}, `[1,2,3]`},
	} {
		segs := make([]json.RawMessage, len(tc.segs))
		for i, s := range tc.segs {
			segs[i] = json.RawMessage(s)
		}
		prefix := json.RawMessage(tc.prefix)
		got := joinArrays(prefix, segs)
		if string(got) != tc.want || !json.Valid(got) {
			t.Errorf("%s + %v = %s, want %s", tc.prefix, tc.segs, got, tc.want)
		}
		if string(prefix) != tc.prefix {
			t.Fatalf("prefix changed: %s", prefix)
		}
	}
}

// An extended value joins its segments once, then stands alone; what it
// added since an ancestor is found through the chain until then.
func TestValLineage(t *testing.T) {
	base := leaf(json.RawMessage(`[0]`))
	v := base
	for i := 1; i <= 5; i++ {
		v = v.extend(json.RawMessage(fmt.Sprintf(`[%d]`, i)))
	}
	if items, ok := v.since(base); !ok || string(items) != `[1,2,3,4,5]` {
		t.Fatalf("since: %s %v", items, ok)
	}
	mid := v.parent().parent()
	if items, ok := v.since(mid); !ok || string(items) != `[4,5]` {
		t.Fatalf("since mid: %s %v", items, ok)
	}
	if got := string(mid.bytes()); got != `[0,1,2,3]` {
		t.Fatalf("mid: %s", got)
	}
	// v's chain still reaches mid; mid, joined, no longer reaches base
	if items, ok := v.since(mid); !ok || string(items) != `[4,5]` {
		t.Fatalf("since mid after mid joined: %s %v", items, ok)
	}
	if _, ok := v.since(base); ok {
		t.Fatal("since across a joined value")
	}
	if got := string(v.bytes()); got != `[0,1,2,3,4,5]` {
		t.Fatalf("bytes: %s", got)
	}
	if v.parent() != nil {
		t.Fatal("joined value keeps its chain")
	}
	if _, ok := v.since(base); ok {
		t.Fatal("since across a joined value")
	}
	if string(base.bytes()) != `[0]` {
		t.Fatalf("base changed: %s", base.bytes())
	}
}

// Readers join and walk a value concurrently (go test -race).
func TestValConcurrentReads(t *testing.T) {
	base := leaf(json.RawMessage(`[]`))
	v := base
	for i := range 200 {
		v = v.extend(json.RawMessage(fmt.Sprintf(`[%d]`, i)))
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var out []int
			if err := json.Unmarshal(v.bytes(), &out); err != nil || len(out) != 200 || out[199] != 199 {
				t.Errorf("bytes: %v %d", err, len(out))
			}
			if items, ok := v.since(base); ok && string(items) != string(v.bytes()) {
				t.Errorf("since: %s", items)
			}
			if x, err := decodedAs[[]int](v); err != nil || len(x) != 200 {
				t.Errorf("decoded: %v %d", err, len(x))
			}
		})
	}
	wg.Wait()
}
