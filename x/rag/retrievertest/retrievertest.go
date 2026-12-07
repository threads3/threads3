// Package retrievertest is the contract suite for paired rag Indexer and
// Retriever implementations.
package retrievertest

import (
	"context"
	"fmt"
	"sync"
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
)

// Factory returns a fresh empty index/retriever pair for dim-dimensional vectors.
type Factory func(dim int) (xrag.Indexer, xrag.Retriever, error)

func vec(dim int, hot int) []float32 {
	v := make([]float32, dim)
	v[hot%dim] = 1
	return v
}

// Run checks recall correctness, filters, TopK, deletion visibility,
// replacement and concurrent writes.
func Run(t *testing.T, newStore Factory) {
	t.Helper()
	ctx := context.Background()
	ix, rt, err := newStore(4)
	if err != nil {
		t.Fatal(err)
	}
	docs := []xrag.Document{
		{ID: "alpha", Content: "red apple", Metadata: map[string]any{"kind": "fruit"}},
		{ID: "beta", Content: "green pear", Metadata: map[string]any{"kind": "fruit"}},
		{ID: "gamma", Content: "blue car", Metadata: map[string]any{"kind": "vehicle"}},
	}
	vecs := [][]float32{vec(4, 0), vec(4, 1), vec(4, 2)}
	if err := ix.Upsert(ctx, docs, vecs); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	hits, err := rt.Retrieve(ctx, xrag.Query{Vector: vec(4, 0), TopK: 2})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if len(hits) == 0 || hits[0].Document.ID != "alpha" {
		t.Fatalf("recall hits %+v", hits)
	}
	if len(hits) > 2 {
		t.Fatalf("topk hits %+v", hits)
	}
	hits, err = rt.Retrieve(ctx, xrag.Query{Vector: vec(4, 0), Filter: map[string]any{"kind": "vehicle"}, TopK: 10})
	if err != nil {
		t.Fatalf("filter retrieve: %v", err)
	}
	if len(hits) != 1 || hits[0].Document.ID != "gamma" {
		t.Fatalf("filter hits %+v", hits)
	}
	if err := ix.Upsert(ctx, docs[:1], [][]float32{vec(4, 3)}); err != nil {
		t.Fatalf("replace: %v", err)
	}
	hits, err = rt.Retrieve(ctx, xrag.Query{Vector: vec(4, 3), TopK: 1})
	if err != nil || len(hits) != 1 || hits[0].Document.ID != "alpha" {
		t.Fatalf("replace hits %+v err %v", hits, err)
	}
	if err := ix.Delete(ctx, []string{"alpha"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	hits, err = rt.Retrieve(ctx, xrag.Query{Vector: vec(4, 3), TopK: 10})
	if err != nil {
		t.Fatalf("post-delete retrieve: %v", err)
	}
	for _, h := range hits {
		if h.Document.ID == "alpha" {
			t.Fatalf("deleted hit visible %+v", hits)
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			id := fmt.Sprintf("w%d", w)
			if err := ix.Upsert(ctx, []xrag.Document{{ID: id, Content: id}}, [][]float32{vec(4, w)}); err != nil {
				errs <- err
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent upsert: %v", err)
	}
}
