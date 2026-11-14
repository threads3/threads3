package rag

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/threads3/framework/kernel/kvstore"
)

// Index stores document chunks in a kernel store under Namespace (one
// sub-namespace per document) and searches them: by meaning when the store
// has an Embedder (kvstore.Index; pgvector on PostgreSQL), else by the
// share of query words found.
type Index struct {
	Store     kvstore.Store
	Namespace []string // default ["rag"]
	Splitter  Splitter
}

// Chunk is a stored piece of a document.
type Chunk struct {
	DocID    string         `json:"doc_id"`
	Source   string         `json:"source,omitempty"`
	Title    string         `json:"title,omitempty"`
	N        int            `json:"chunk"`
	Text     string         `json:"text"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// Hit is a search result.
type Hit struct {
	Chunk
	Score float64 `json:"score"`
}

func (ix *Index) ns(extra ...string) []string {
	base := ix.Namespace
	if len(base) == 0 {
		base = []string{"rag"}
	}
	return append(append([]string(nil), base...), extra...)
}

// docNS is a document's sub-namespace: a hash keeps any id within the
// store's label rules (no "/", bounded length).
func (ix *Index) docNS(docID string) []string {
	sum := sha256.Sum256([]byte(docID))
	return ix.ns("d" + hex.EncodeToString(sum[:8]))
}

// Add splits and stores documents; a document added again replaces its
// previous chunks. Returns the number of chunks stored.
func (ix *Index) Add(ctx context.Context, docs ...Document) (int, error) {
	if err := ix.check(ctx); err != nil {
		return 0, err
	}
	n := 0
	for _, d := range docs {
		if d.ID == "" {
			d.ID = d.Source
		}
		if d.ID == "" {
			return n, fmt.Errorf("rag: document without id or source")
		}
		if err := ix.Delete(ctx, d.ID); err != nil {
			return n, err
		}
		for i, text := range ix.Splitter.Split(d.Text) {
			c := Chunk{DocID: d.ID, Source: d.Source, Title: d.Title, N: i + 1, Text: text, Metadata: d.Metadata}
			if err := ix.Store.Put(ctx, ix.docNS(d.ID), "c"+strconv.Itoa(i+1), c, kvstore.IndexFields("text")); err != nil {
				return n, err
			}
			n++
		}
	}
	return n, nil
}

// Delete removes a document's chunks.
func (ix *Index) Delete(ctx context.Context, docID string) error {
	if err := ix.check(ctx); err != nil {
		return err
	}
	ns := ix.docNS(docID)
	for {
		items, err := ix.Store.Search(ctx, kvstore.Query{Prefix: ns, Limit: 500})
		if err != nil {
			return err
		}
		if len(items) == 0 {
			return nil
		}
		for _, it := range items {
			if err := ix.Store.Delete(ctx, it.Namespace, it.Key); err != nil {
				return err
			}
		}
	}
}

// Search returns the k best chunks for query (k ≤ 0: 5); filter keeps
// chunks whose top-level fields (doc_id, source, title) equal the values.
func (ix *Index) Search(ctx context.Context, query string, k int, filter map[string]any) ([]Hit, error) {
	if err := ix.check(ctx); err != nil {
		return nil, err
	}
	if k <= 0 {
		k = 5
	}
	items, err := ix.Store.Search(ctx, kvstore.Query{Prefix: ix.ns(), Query: query, Filter: filter, Limit: k})
	if err != nil {
		return nil, err
	}
	out := make([]Hit, 0, len(items))
	for _, it := range items {
		var c Chunk
		if err := json.Unmarshal(it.Value, &c); err != nil {
			return nil, fmt.Errorf("rag: stored chunk %s: %w", it.Key, err)
		}
		out = append(out, Hit{Chunk: c, Score: it.Score})
	}
	return out, nil
}
