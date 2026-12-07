package rag

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iter"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/kv"
)

// Pipeline is a durable incremental indexing pipeline:
// Loader → Transformer chain → Embedder → Indexer. Document content hashes
// in State skip unchanged documents on later runs; completed document steps
// are memoized when a crashed workflow is replayed.
type Pipeline struct {
	Loader       Loader
	Transformers []Transformer
	Embedder     Embedder
	Indexer      Indexer
	State        kv.Store
	Namespace    []string
	BatchSize    int
}

// PipelineStats summarizes one indexing run.
type PipelineStats struct {
	Documents int `json:"documents"`
	Indexed   int `json:"indexed"`
	Skipped   int `json:"skipped"`
}

type pipelineState struct {
	Hash string `json:"hash"`
}

// Run indexes src inside a durable workflow. Loader iteration itself is
// deterministic streaming; every document mutation is a memoized durable step.
func (p Pipeline) Run(c durable.Ctx, src Source) (PipelineStats, error) {
	if p.Loader == nil || p.Embedder == nil || p.Indexer == nil || p.State == nil {
		return PipelineStats{}, errors.New("rag: incomplete pipeline")
	}
	batch := p.BatchSize
	if batch <= 0 {
		batch = 32
	}
	seq := p.Loader.Load(c, src)
	for _, t := range p.Transformers {
		if t != nil {
			seq = t.Transform(c, seq)
		}
	}
	var stats PipelineStats
	n := 0
	for doc, err := range seq {
		if err != nil {
			return stats, err
		}
		if doc.ID == "" {
			return stats, errors.New("rag: pipeline document without id")
		}
		n++
		part, err := durable.Step(c, "index-document", func(ctx context.Context) (PipelineStats, error) {
			return p.indexDocument(ctx, doc)
		})
		if err != nil {
			return stats, err
		}
		stats.Documents++
		stats.Indexed += part.Indexed
		stats.Skipped += part.Skipped
		if n%batch == 0 && c.Err() != nil {
			return stats, c.Err()
		}
	}
	return stats, nil
}

func (p Pipeline) indexDocument(ctx context.Context, doc Document) (PipelineStats, error) {
	h := docHash(doc)
	ns := p.Namespace
	if len(ns) == 0 {
		ns = []string{"rag", "pipeline"}
	}
	idSum := sha256.Sum256([]byte(doc.ID))
	key := "d" + hex.EncodeToString(idSum[:12])
	if it, err := p.State.Get(ctx, ns, key); err == nil {
		var st pipelineState
		if json.Unmarshal(it.Value, &st) == nil && st.Hash == h {
			return PipelineStats{Documents: 1, Skipped: 1}, nil
		}
	} else if !errors.Is(err, kv.ErrNotFound) {
		return PipelineStats{}, err
	}
	vecs, err := p.Embedder.Embed(ctx, []string{doc.Content})
	if err != nil {
		return PipelineStats{}, err
	}
	if len(vecs) != 1 {
		return PipelineStats{}, fmt.Errorf("rag: embedder returned %d vectors for one document", len(vecs))
	}
	if err := p.Indexer.Upsert(ctx, []Document{doc}, vecs); err != nil {
		return PipelineStats{}, err
	}
	if err := p.State.Put(ctx, ns, key, pipelineState{Hash: h}); err != nil {
		return PipelineStats{}, err
	}
	return PipelineStats{Documents: 1, Indexed: 1}, nil
}

func docHash(d Document) string {
	blocks, _ := json.Marshal(d.Blocks)
	meta, _ := json.Marshal(d.Metadata)
	sum := sha256.Sum256([]byte(d.ID + "\x00" + d.Content + "\x00" + string(blocks) + "\x00" + string(meta)))
	return hex.EncodeToString(sum[:])
}

// Seq collects a finite document iterator. It is a convenience for tests and
// small local pipelines; streaming users should consume the iterator directly.
func Seq(ctx context.Context, seq iter.Seq2[Document, error]) ([]Document, error) {
	var out []Document
	for d, err := range seq {
		if err != nil {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		out = append(out, d)
	}
	return out, nil
}
