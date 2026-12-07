package rag_test

import (
	"context"
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

func TestMemoryIndexerContract(t *testing.T) {
	retrievertest.Run(t, func(int) (xrag.Indexer, xrag.Retriever, error) {
		m := xrag.NewMemoryIndexer()
		return m, m, nil
	})
}

func TestMemoryIndexerFilterNullAndJSONNumbers(t *testing.T) {
	m := xrag.NewMemoryIndexer()
	ctx := context.Background()
	err := m.Upsert(ctx, []xrag.Document{
		{ID: "one", Content: "one", Metadata: map[string]any{"n": float64(1), "nil": nil}},
	}, [][]float32{{1, 0, 0, 0}})
	if err != nil {
		t.Fatal(err)
	}
	hits, err := m.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0, 0, 0}, Filter: map[string]any{"n": 1}, TopK: 1})
	if err != nil || len(hits) != 1 {
		t.Fatalf("number hits %+v err %v", hits, err)
	}
	hits, err = m.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0, 0, 0}, Filter: map[string]any{"missing": nil}, TopK: 1})
	if err != nil || len(hits) != 0 {
		t.Fatalf("missing hits %+v err %v", hits, err)
	}
	hits, err = m.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0, 0, 0}, Filter: map[string]any{"nil": nil}, TopK: 1})
	if err != nil || len(hits) != 1 {
		t.Fatalf("nil hits %+v err %v", hits, err)
	}
}

func TestMemoryIndexerRejectsInconsistentVectorDimensions(t *testing.T) {
	m := xrag.NewMemoryIndexer()
	ctx := context.Background()
	if err := m.Upsert(ctx, []xrag.Document{{ID: "one", Content: "one"}}, [][]float32{{1, 0}}); err != nil {
		t.Fatal(err)
	}
	if err := m.Upsert(ctx, []xrag.Document{{ID: "two", Content: "two"}}, [][]float32{{1, 0, 0}}); err == nil {
		t.Fatal("upsert accepted mismatched dimension")
	}
	if _, err := m.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0, 0}}); err == nil {
		t.Fatal("retrieve accepted mismatched dimension")
	}
}
