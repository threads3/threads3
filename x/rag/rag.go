// Package rag defines the component interfaces of the retrieval ecosystem.
// Implementations are ordinary values: loaders and transformers stream
// documents, embedders vectorize text, indexers store document/vector pairs,
// retrievers query them, and rerankers reorder hits.
package rag

import (
	"context"
	"io"
	"iter"

	"github.com/threads3/threads3/schema"
)

// Document is one retrievable document or chunk. Content is its plain text;
// Blocks carry non-text content when a loader preserves it. Metadata uses
// stable keys such as source, page, section, mime and created_at.
type Document struct {
	ID       string         `json:"id"`
	Content  string         `json:"content"`
	Blocks   []schema.Block `json:"blocks,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// MetaParentID marks the unsplit parent document ID of chunks produced by a Transformer.
const MetaParentID = "rag.parent_id"

// Source identifies input for a Loader. Open streams the bytes for local or
// in-memory sources; scheme-aware loaders may use URI instead.
type Source struct {
	URI      string
	Name     string
	Metadata map[string]any
	Open     func(context.Context) (io.ReadCloser, error)
}

// Loader streams documents from src. Implementations must close a reader
// they successfully open.
type Loader interface {
	Load(ctx context.Context, src Source) iter.Seq2[Document, error]
}

// Transformer streams a transformed document sequence: splitting, cleaning,
// deduplication or metadata extraction.
type Transformer interface {
	Transform(ctx context.Context, docs iter.Seq2[Document, error]) iter.Seq2[Document, error]
}

// Embedder turns texts into dense vectors. Every vector has Dim dimensions.
type Embedder interface {
	Embed(ctx context.Context, texts []string) ([][]float32, error)
	Dim() int
}

// Indexer stores document/vector pairs. Upsert is idempotent for a document
// ID: writing the same pair again replaces the old version.
type Indexer interface {
	Upsert(ctx context.Context, docs []Document, vecs [][]float32) error
	Delete(ctx context.Context, ids []string) error
}

// Query selects retrieval results. Text and Vector may be used together by
// hybrid retrievers. Filter matches document metadata exactly; TopK limits
// results; Hybrid asks implementations to combine lexical and vector evidence.
type Query struct {
	Text   string
	Vector []float32
	Filter map[string]any
	TopK   int
	Hybrid bool
}

// Hit is one retrieval result.
type Hit struct {
	Document Document `json:"document"`
	Score    float64  `json:"score"`
}

// Retriever returns hits ordered by descending score.
type Retriever interface {
	Retrieve(ctx context.Context, q Query) ([]Hit, error)
}

// Reranker reorders hits and may replace their scores.
type Reranker interface {
	Rerank(ctx context.Context, query string, hits []Hit) ([]Hit, error)
}
