package rag

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/kv"
)

// Pipeline is a durable incremental indexing pipeline:
// Loader → Transformer chain → Embedder → Indexer. Document content hashes
// in State skip unchanged documents on later runs; completed document steps
// are memoized when a crashed workflow is replayed. A generation fence keeps
// replayed pruning from deleting chunks written by newer runs.
type Pipeline struct {
	Loader       Loader
	Transformers []Transformer
	Embedder     Embedder
	Indexer      Indexer
	State        kv.Store
	Namespace    []string
}

// PipelineStats summarizes one indexing run.
type PipelineStats struct {
	Documents int `json:"documents"`
	Indexed   int `json:"indexed"`
	Skipped   int `json:"skipped"`
}

type pipelineState struct {
	Hash       string `json:"hash"`
	ID         string `json:"id"`
	Parent     string `json:"parent,omitempty"`
	Generation int64  `json:"generation"`
	Deleting   bool   `json:"deleting,omitempty"`
}

type pipelineGeneration struct {
	N int64 `json:"n"`
}

const pipelineGenerationKey = "generation"

// Run indexes src inside a durable workflow. Loader iteration itself is
// deterministic streaming; every document mutation is a memoized durable step.
func (p Pipeline) Run(c durable.Ctx, src Source) (PipelineStats, error) {
	if p.Loader == nil || p.Embedder == nil || p.Indexer == nil || p.State == nil || len(p.Namespace) == 0 {
		return PipelineStats{}, errors.New("rag: incomplete pipeline")
	}
	seq := p.Loader.Load(c, src)
	loadedParents := map[string]bool{}
	base := seq
	seq = func(yield func(Document, error) bool) {
		base(func(d Document, err error) bool {
			if err == nil && d.ID != "" {
				loadedParents[d.ID] = true
			}
			return yield(d, err)
		})
	}
	for _, t := range p.Transformers {
		if t != nil {
			seq = t.Transform(c, seq)
		}
	}
	generation, err := durable.Step(c, "pipeline-generation", func(ctx context.Context) (int64, error) {
		return p.nextGeneration(ctx)
	})
	if err != nil {
		return PipelineStats{}, err
	}
	var stats PipelineStats
	seen := map[string]bool{}
	parents := map[string]bool{}
	for doc, err := range seq {
		if err != nil {
			return stats, err
		}
		if doc.ID == "" {
			return stats, errors.New("rag: pipeline document without id")
		}
		seen[doc.ID] = true
		if parent, _ := doc.Metadata[MetaParentID].(string); parent != "" {
			parents[parent] = true
		}
		part, err := durable.Step(c, "index-document", func(ctx context.Context) (PipelineStats, error) {
			return p.indexDocument(ctx, doc, generation)
		})
		if err != nil {
			return stats, err
		}
		stats.Documents++
		stats.Indexed += part.Indexed
		stats.Skipped += part.Skipped
		if err := c.Err(); err != nil {
			return stats, err
		}
	}
	for id := range loadedParents {
		parents[id] = true
	}
	if _, err := durable.Step(c, "prune-documents", func(ctx context.Context) (int, error) {
		return p.prune(ctx, seen, parents, generation)
	}); err != nil {
		return stats, err
	}
	return stats, nil
}

func (p Pipeline) prune(ctx context.Context, seen map[string]bool, parents map[string]bool, generation int64) (int, error) {
	ns := p.Namespace
	type staleEntry struct {
		key   string
		state pipelineState
	}
	var stale []staleEntry
	for offset := 0; ; offset += 500 {
		items, err := p.State.Search(ctx, kv.Query{Prefix: ns, Limit: 500, Offset: offset})
		if err != nil {
			return 0, err
		}
		for _, it := range items {
			var st pipelineState
			if json.Unmarshal(it.Value, &st) != nil || st.ID == "" || st.Parent == "" {
				continue
			}
			if st.Generation > generation {
				continue
			}
			if parents[st.Parent] && !seen[st.ID] {
				stale = append(stale, staleEntry{key: it.Key, state: st})
			}
		}
		if len(items) < 500 {
			break
		}
	}
	if len(stale) == 0 {
		return 0, nil
	}
	ids := make([]string, 0, len(stale))
	for _, entry := range stale {
		ids = append(ids, entry.state.ID)
		if !entry.state.Deleting {
			entry.state.Deleting = true
			if err := p.State.Put(ctx, ns, entry.key, entry.state); err != nil {
				return 0, err
			}
		}
	}
	if err := p.Indexer.Delete(ctx, ids); err != nil {
		return 0, err
	}
	for _, entry := range stale {
		key := entry.key
		if err := p.State.Delete(ctx, ns, key); err != nil {
			return 0, err
		}
	}
	return len(stale), nil
}

func (p Pipeline) nextGeneration(ctx context.Context) (int64, error) {
	ns := p.Namespace
	var gen pipelineGeneration
	it, err := p.State.Get(ctx, ns, pipelineGenerationKey)
	if err == nil {
		if err := json.Unmarshal(it.Value, &gen); err != nil {
			return 0, err
		}
	} else if !errors.Is(err, kv.ErrNotFound) {
		return 0, err
	}
	if gen.N == math.MaxInt64 {
		return 0, errors.New("rag: pipeline generation overflow")
	}
	gen.N++
	if err := p.State.Put(ctx, ns, pipelineGenerationKey, gen); err != nil {
		return 0, err
	}
	return gen.N, nil
}

func (p Pipeline) indexDocument(ctx context.Context, doc Document, generation int64) (PipelineStats, error) {
	h := docHash(doc)
	ns := p.Namespace
	idSum := sha256.Sum256([]byte(doc.ID))
	key := "d" + hex.EncodeToString(idSum[:12])
	writeGeneration := generation
	if it, err := p.State.Get(ctx, ns, key); err == nil {
		var st pipelineState
		if json.Unmarshal(it.Value, &st) == nil {
			if st.Generation > writeGeneration {
				writeGeneration = st.Generation
			}
			if st.Hash == h && !st.Deleting {
				if st.Generation < generation {
					st.Generation = generation
					st.ID = doc.ID
					st.Parent = parentOf(doc)
					if err := p.State.Put(ctx, ns, key, st); err != nil {
						return PipelineStats{}, err
					}
				}
				return PipelineStats{Documents: 1, Skipped: 1}, nil
			}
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
	if err := p.State.Put(ctx, ns, key, pipelineState{Hash: h, ID: doc.ID, Parent: parentOf(doc), Generation: writeGeneration}); err != nil {
		return PipelineStats{}, err
	}
	return PipelineStats{Documents: 1, Indexed: 1}, nil
}

func parentOf(d Document) string {
	p, _ := d.Metadata[MetaParentID].(string)
	return p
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
