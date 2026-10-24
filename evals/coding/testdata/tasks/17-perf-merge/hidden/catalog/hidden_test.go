package catalog

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"
)

// naive is the original implementation, kept as the behavioural oracle.
func naive(lists ...[]Record) []Record {
	var out []Record
	for _, l := range lists {
		for _, r := range l {
			k := strings.ToLower(strings.TrimSpace(r.Key))
			if k == "" {
				continue
			}
			found := -1
			for i := range out {
				if strings.ToLower(strings.TrimSpace(out[i].Key)) == k {
					found = i
					break
				}
			}
			if found < 0 {
				cp := r
				cp.Tags = append([]string(nil), r.Tags...)
				out = append(out, cp)
				continue
			}
			for _, t := range r.Tags {
				has := false
				for _, x := range out[found].Tags {
					if x == t {
						has = true
						break
					}
				}
				if !has {
					out[found].Tags = append(out[found].Tags, t)
				}
			}
		}
	}
	return out
}

func same(a, b []Record) error {
	if len(a) != len(b) {
		return fmt.Errorf("len %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i].Key != b[i].Key || a[i].Name != b[i].Name || len(a[i].Tags) != len(b[i].Tags) {
			return fmt.Errorf("record %d: %#v vs %#v", i, a[i], b[i])
		}
		for j := range a[i].Tags {
			if a[i].Tags[j] != b[i].Tags[j] {
				return fmt.Errorf("record %d tag %d: %#v vs %#v", i, j, a[i], b[i])
			}
		}
	}
	return nil
}

func randomLists(r *rand.Rand, nLists, n, keys, tags int) [][]Record {
	keyForms := func(k int) string {
		base := fmt.Sprintf("sku-%d", k)
		switch r.Intn(4) {
		case 0:
			return strings.ToUpper(base)
		case 1:
			return "  " + base
		case 2:
			return base + "\t"
		}
		return base
	}
	var lists [][]Record
	for l := 0; l < nLists; l++ {
		var recs []Record
		for i := 0; i < n; i++ {
			rec := Record{Key: keyForms(r.Intn(keys)), Name: fmt.Sprintf("n%d", r.Intn(5))}
			if r.Intn(20) == 0 {
				rec.Key = strings.Repeat(" ", r.Intn(3))
			}
			for t := r.Intn(4); t > 0; t-- {
				tag := fmt.Sprintf("t%d", r.Intn(tags))
				if r.Intn(5) == 0 {
					tag = strings.ToUpper(tag)
				}
				rec.Tags = append(rec.Tags, tag)
			}
			recs = append(recs, rec)
		}
		lists = append(lists, recs)
	}
	return lists
}

func TestHiddenMatchesOriginalBehaviour(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	for round := 0; round < 300; round++ {
		lists := randomLists(r, 1+r.Intn(4), r.Intn(40), 1+r.Intn(15), 1+r.Intn(8))
		want := naive(lists...)
		got := MergeUnique(lists...)
		if err := same(got, want); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
}

func TestHiddenNoAliasing(t *testing.T) {
	a := []Record{{Key: "k", Tags: make([]string, 1, 10)}}
	a[0].Tags[0] = "x"
	b := []Record{{Key: "K", Tags: []string{"y"}}}
	got := MergeUnique(a, b)
	if len(a[0].Tags) != 1 || a[0].Tags[:2][1] != "" {
		t.Fatalf("input backing array written: %q", a[0].Tags[:2])
	}
	got[0].Tags[0] = "changed"
	if a[0].Tags[0] != "x" {
		t.Fatal("result aliases the input")
	}
	again := MergeUnique(a, b)
	if err := same(again, []Record{{Key: "k", Tags: []string{"x", "y"}}}); err != nil {
		t.Fatalf("second merge: %v", err)
	}
}

func run(t *testing.T, limit time.Duration, f func()) {
	t.Helper()
	done := make(chan struct{})
	start := time.Now()
	go func() { f(); close(done) }()
	select {
	case <-done:
		t.Logf("took %s", time.Since(start))
	case <-time.After(limit):
		t.Fatalf("MergeUnique still running after %s", limit)
	}
}

func TestHiddenLargeCatalog(t *testing.T) {
	var a, b []Record
	for i := 0; i < 150000; i++ {
		a = append(a, Record{Key: fmt.Sprintf("SKU-%d", i), Name: "n", Tags: []string{"base"}})
	}
	for i := 0; i < 150000; i++ {
		b = append(b, Record{Key: fmt.Sprintf(" sku-%d ", i*2), Tags: []string{"feed-b"}})
	}
	var got []Record
	run(t, 3*time.Second, func() { got = MergeUnique(a, b) })
	if len(got) != 225000 {
		t.Fatalf("got %d records, want 225000", len(got))
	}
	if got[2].Key != "SKU-2" || len(got[2].Tags) != 2 || got[2].Tags[1] != "feed-b" || len(got[1].Tags) != 1 {
		t.Fatalf("records: %#v %#v", got[1], got[2])
	}
	if got[150000].Key != " sku-150000 " {
		t.Fatalf("appended record: %#v", got[150000])
	}
}

func TestHiddenHotKey(t *testing.T) {
	var feed []Record
	for i := 0; i < 40000; i++ {
		feed = append(feed, Record{Key: "HOT", Tags: []string{fmt.Sprintf("tag-%d", i), "common"}})
	}
	var got []Record
	run(t, 3*time.Second, func() { got = MergeUnique(feed) })
	if len(got) != 1 || len(got[0].Tags) != 40001 || got[0].Tags[0] != "tag-0" || got[0].Tags[1] != "common" || got[0].Tags[40000] != "tag-39999" {
		t.Fatalf("hot key: %d records, %d tags", len(got), len(got[0].Tags))
	}
}
