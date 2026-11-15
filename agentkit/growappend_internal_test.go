package agentkit

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/threads3/framework/schema"
)

func msgN(s string) schema.Message { return schema.Message{ID: s, Role: schema.RoleUser} }

// Two folds from the same older list (a fork, a replay) must not write
// into each other's elements; the newest list grows in place.
func TestGrowAppendForkSafe(t *testing.T) {
	base := growAppend(nil, []schema.Message{msgN("a")})
	one := growAppend(base, []schema.Message{msgN("b")})
	two := growAppend(base, []schema.Message{msgN("c")}) // same base: must copy
	if one[1].ID != "b" || two[1].ID != "c" || len(base) != 1 {
		t.Fatalf("fork clobbered: %v %v", one, two)
	}
	three := growAppend(one, []schema.Message{msgN("d")}) // newest of its array: in place
	if &three[0] != &one[0] || three[2].ID != "d" || one[1].ID != "b" {
		t.Fatal("newest list did not grow in place")
	}
	if again := growAppend(one, []schema.Message{msgN("e")}); &again[0] == &one[0] || three[2].ID != "d" {
		t.Fatal("an older list of the array appended in place")
	}
	// concurrent folds from one list: each result keeps its own element
	var wg sync.WaitGroup
	res := make([][]schema.Message, 16)
	for i := range res {
		wg.Go(func() { res[i] = growAppend(three, []schema.Message{msgN(fmt.Sprint(i))}) })
	}
	wg.Wait()
	for i, r := range res {
		if r[3].ID != fmt.Sprint(i) {
			t.Fatalf("concurrent fold %d sees %s", i, r[3].ID)
		}
	}
	runtime.GC() // cleanups drop claims of collected arrays (no leak)
}
