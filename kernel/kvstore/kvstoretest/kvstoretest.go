// Package kvstoretest is the contract suite every kvstore.Store must pass.
package kvstoretest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/kernel/kvstore"
)

// Embedder is a deterministic test embedder: one dimension per word of a
// fixed vocabulary (texts sharing words point the same way).
type Embedder struct{ Calls int }

var vocab = []string{"pizza", "pasta", "italian", "food", "cat", "dog", "pet", "code", "go"}

func (e *Embedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	e.Calls++
	out := make([][]float32, len(texts))
	for i, t := range texts {
		v := make([]float32, len(vocab))
		t = strings.ToLower(t)
		for j, w := range vocab {
			if strings.Contains(t, w) {
				v[j] = 1
			}
		}
		out[i] = v
	}
	return out, nil
}

// Run checks a store; open returns a fresh, empty one, with semantic
// search when index is set.
func Run(t *testing.T, open func(t *testing.T, index *kvstore.Index) kvstore.Store) {
	ctx := context.Background()
	t.Run("CRUD", func(t *testing.T) {
		st := open(t, nil)
		ns := []string{"alice", "memories"}
		if _, err := st.Get(ctx, ns, "m1"); !errors.Is(err, kvstore.ErrNotFound) {
			t.Fatalf("missing: %v", err)
		}
		if err := st.Put(ctx, ns, "m1", map[string]any{"food": "pizza"}); err != nil {
			t.Fatal(err)
		}
		it, err := st.Get(ctx, ns, "m1")
		if err != nil || !slices.Equal(it.Namespace, ns) || it.Key != "m1" || it.CreatedAt.IsZero() {
			t.Fatalf("get: %+v %v", it, err)
		}
		time.Sleep(5 * time.Millisecond)
		if err := st.Put(ctx, ns, "m1", map[string]any{"food": "pasta"}); err != nil {
			t.Fatal(err)
		}
		up, _ := st.Get(ctx, ns, "m1")
		var v struct{ Food string }
		if up.Decode(&v) != nil || v.Food != "pasta" || !up.CreatedAt.Equal(it.CreatedAt) || !up.UpdatedAt.After(it.UpdatedAt) {
			t.Fatalf("replace: %+v", up)
		}
		if err := st.Delete(ctx, ns, "m1"); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Get(ctx, ns, "m1"); !errors.Is(err, kvstore.ErrNotFound) {
			t.Fatalf("after delete: %v", err)
		}
		if err := st.Delete(ctx, ns, "m1"); err != nil {
			t.Fatalf("delete absent: %v", err)
		}
	})
	t.Run("Validation", func(t *testing.T) {
		st := open(t, nil)
		for _, c := range []struct {
			ns  []string
			key string
			v   any
		}{{nil, "k", map[string]any{}}, {[]string{""}, "k", map[string]any{}}, {[]string{"a/b"}, "k", map[string]any{}},
			{[]string{"a"}, "", map[string]any{}}, {[]string{"a"}, "k", "not an object"}, {[]string{"a"}, "k", []int{1}}} {
			if err := st.Put(ctx, c.ns, c.key, c.v); err == nil {
				t.Errorf("put %v %q %v accepted", c.ns, c.key, c.v)
			}
		}
	})
	t.Run("ListAndFilter", func(t *testing.T) {
		st := open(t, nil)
		put := func(ns []string, key string, v map[string]any) {
			t.Helper()
			if err := st.Put(ctx, ns, key, v); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Millisecond)
		}
		put([]string{"alice", "memories"}, "a", map[string]any{"kind": "pref", "n": 1})
		put([]string{"alice", "notes"}, "b", map[string]any{"kind": "fact", "n": 2})
		put([]string{"bob", "memories"}, "c", map[string]any{"kind": "pref", "n": 3})
		got, err := st.Search(ctx, kvstore.Query{Prefix: []string{"alice"}})
		if err != nil || len(got) != 2 || got[0].Key != "b" || got[1].Key != "a" {
			t.Fatalf("prefix (newest first): %v %v", keys(got), err)
		}
		if got, _ = st.Search(ctx, kvstore.Query{}); len(got) != 3 {
			t.Fatalf("all: %v", keys(got))
		}
		if got, _ = st.Search(ctx, kvstore.Query{Filter: map[string]any{"kind": "pref"}}); !slices.Equal(keys(got), []string{"c", "a"}) {
			t.Fatalf("filter: %v", keys(got))
		}
		if got, _ = st.Search(ctx, kvstore.Query{Filter: map[string]any{"n": 2}}); !slices.Equal(keys(got), []string{"b"}) {
			t.Fatalf("number filter: %v", keys(got))
		}
		if got, _ = st.Search(ctx, kvstore.Query{Limit: 1, Offset: 1}); !slices.Equal(keys(got), []string{"b"}) {
			t.Fatalf("paging: %v", keys(got))
		}
		if got, _ = st.Search(ctx, kvstore.Query{Prefix: []string{"ali"}}); len(got) != 0 {
			t.Fatalf("prefix matches whole labels only: %v", keys(got))
		}
		nss, err := st.ListNamespaces(ctx, nil, 1)
		if err != nil || len(nss) != 2 || nss[0][0] != "alice" || nss[1][0] != "bob" {
			t.Fatalf("namespaces depth 1: %v %v", nss, err)
		}
		if nss, _ = st.ListNamespaces(ctx, []string{"alice"}, 0); len(nss) != 2 || nss[0][1] != "memories" || nss[1][1] != "notes" {
			t.Fatalf("namespaces under alice: %v", nss)
		}
	})
	t.Run("KeywordSearch", func(t *testing.T) {
		st := open(t, nil)
		_ = st.Put(ctx, []string{"u"}, "1", map[string]any{"text": "likes pizza and pasta"})
		_ = st.Put(ctx, []string{"u"}, "2", map[string]any{"text": "has a cat"})
		got, err := st.Search(ctx, kvstore.Query{Prefix: []string{"u"}, Query: "pizza pasta"})
		if err != nil || !slices.Equal(keys(got), []string{"1"}) || got[0].Score != 1 {
			t.Fatalf("keyword: %+v %v", got, err)
		}
		// case, LIKE metacharacters and CJK agree with the in-process ranking
		_ = st.Put(ctx, []string{"u"}, "3", map[string]any{"text": "Ships 100% PIZZA_BOX 披萨"})
		if got, _ = st.Search(ctx, kvstore.Query{Prefix: []string{"u"}, Query: "pizza_box"}); !slices.Equal(keys(got), []string{"3"}) {
			t.Fatalf("underscore / case: %v", keys(got))
		}
		if got, _ = st.Search(ctx, kvstore.Query{Prefix: []string{"u"}, Query: "100%"}); !slices.Equal(keys(got), []string{"3"}) {
			t.Fatalf("percent: %v", keys(got))
		}
		if got, _ = st.Search(ctx, kvstore.Query{Prefix: []string{"u"}, Query: "披萨"}); !slices.Equal(keys(got), []string{"3"}) {
			t.Fatalf("cjk: %v", keys(got))
		}
		if got, _ = st.Search(ctx, kvstore.Query{Prefix: []string{"u"}, Query: "p_zza"}); len(got) != 0 {
			t.Fatalf("_ must not be a wildcard: %v", keys(got))
		}
	})
	t.Run("SemanticSearch", func(t *testing.T) {
		emb := &Embedder{}
		st := open(t, &kvstore.Index{Embed: emb, Fields: []string{"text"}})
		_ = st.Put(ctx, []string{"u"}, "food", map[string]any{"text": "italian food: pizza", "other": "cat"})
		_ = st.Put(ctx, []string{"u"}, "pet", map[string]any{"text": "my pet dog"})
		_ = st.Put(ctx, []string{"u"}, "hidden", map[string]any{"text": "pizza"}, kvstore.NoIndex())
		_ = st.Put(ctx, []string{"u"}, "other", map[string]any{"text": "x", "other": "pizza pasta"}, kvstore.IndexFields("other"))
		got, err := st.Search(ctx, kvstore.Query{Prefix: []string{"u"}, Query: "what pizza food do they like"})
		if err != nil || len(got) == 0 || got[0].Key != "food" {
			t.Fatalf("semantic: %v %v", keys(got), err)
		}
		if slices.Contains(keys(got), "hidden") || slices.Contains(keys(got), "pet") {
			t.Fatalf("unindexed or unrelated items ranked: %v", keys(got))
		}
		if !slices.Contains(keys(got), "other") {
			t.Fatalf("per-item index fields ignored: %v", keys(got))
		}
	})
}

func keys(items []kvstore.Item) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.Key
	}
	return out
}
