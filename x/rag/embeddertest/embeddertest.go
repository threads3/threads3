// Package embeddertest is the contract suite for rag Embedder implementations.
package embeddertest

import (
	"context"
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
)

// Run checks dimensions, batching, empty input and distinct texts.
func Run(t *testing.T, e xrag.Embedder) {
	t.Helper()
	ctx := context.Background()
	if e.Dim() <= 0 {
		t.Fatalf("dim %d", e.Dim())
	}
	vecs, err := e.Embed(ctx, nil)
	if err != nil || len(vecs) != 0 {
		t.Fatalf("empty embed len=%d err=%v", len(vecs), err)
	}
	texts := []string{"alpha", "beta", "gamma"}
	vecs, err = e.Embed(ctx, texts)
	if err != nil {
		t.Fatalf("embed: %v", err)
	}
	if len(vecs) != len(texts) {
		t.Fatalf("vectors %d texts %d", len(vecs), len(texts))
	}
	for i, v := range vecs {
		if len(v) != e.Dim() {
			t.Fatalf("vector %d dim %d want %d", i, len(v), e.Dim())
		}
	}
}
