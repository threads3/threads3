package rag_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"iter"
	"testing"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/log"
	xrag "github.com/threads3/threads3/x/rag"
)

type staticLoader struct{ docs []xrag.Document }

func (l staticLoader) Load(context.Context, xrag.Source) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		for _, d := range l.docs {
			if !yield(d, nil) {
				return
			}
		}
	}
}

type dropTransformer struct{}

func (dropTransformer) Transform(_ context.Context, docs iter.Seq2[xrag.Document, error]) iter.Seq2[xrag.Document, error] {
	return func(yield func(xrag.Document, error) bool) {
		for _, err := range docs {
			if err != nil && !yield(xrag.Document{}, err) {
				return
			}
		}
	}
}

type testEmbedder struct{ calls int }

func (e *testEmbedder) Dim() int { return 2 }
func (e *testEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	e.calls += len(texts)
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = []float32{1, 0}
	}
	return out, nil
}

func TestPipelineIndexesAndSkipsUnchangedDocuments(t *testing.T) {
	ctx := context.Background()
	emb := new(testEmbedder)
	ix := xrag.NewMemoryIndexer()
	pipe := xrag.Pipeline{
		Loader:   staticLoader{docs: []xrag.Document{{ID: "one", Content: "alpha"}, {ID: "one", Content: "alpha"}}},
		Embedder: emb, Indexer: ix, State: kv.NewMemory(nil), Namespace: []string{"rag", "test"},
	}
	store := log.NewMemory()
	run, err := durable.Run(ctx, store, "index", func(c durable.Ctx) (xrag.PipelineStats, error) {
		return pipe.Run(c, xrag.BytesSource("one.txt", []byte("alpha")))
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Out.Documents != 2 || run.Out.Indexed != 1 || run.Out.Skipped != 1 {
		t.Fatalf("stats %+v", run.Out)
	}
	if emb.calls != 1 {
		t.Fatalf("embed calls %d", emb.calls)
	}
	hits, err := ix.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0}, TopK: 10})
	if err != nil || len(hits) != 1 {
		t.Fatalf("hits %+v err %v", hits, err)
	}
}

func TestPipelinePrunesTrailingChunks(t *testing.T) {
	ctx := context.Background()
	emb := new(testEmbedder)
	ix := xrag.NewMemoryIndexer()
	docs := []xrag.Document{
		{ID: "p#1", Content: "one", Metadata: map[string]any{xrag.MetaParentID: "p"}},
		{ID: "p#2", Content: "two", Metadata: map[string]any{xrag.MetaParentID: "p"}},
	}
	loader := staticLoader{docs: docs}
	pipe := xrag.Pipeline{Loader: loader, Embedder: emb, Indexer: ix, State: kv.NewMemory(nil), Namespace: []string{"rag", "prune"}}
	_, err := durable.Run(ctx, log.NewMemory(), "index", func(c durable.Ctx) (xrag.PipelineStats, error) { return pipe.Run(c, xrag.BytesSource("p.txt", nil)) })
	if err != nil {
		t.Fatal(err)
	}
	pipe.Loader = staticLoader{docs: docs[:1]}
	_, err = durable.Run(ctx, log.NewMemory(), "index2", func(c durable.Ctx) (xrag.PipelineStats, error) { return pipe.Run(c, xrag.BytesSource("p.txt", nil)) })
	if err != nil {
		t.Fatal(err)
	}
	hits, err := ix.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0}, TopK: 10})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hits {
		if h.Document.ID == "p#2" {
			t.Fatalf("stale hit %+v", hits)
		}
	}
}

func TestPipelinePrunesChunksWhenParentProducesNone(t *testing.T) {
	ctx := context.Background()
	ix := xrag.NewMemoryIndexer()
	docs := []xrag.Document{{ID: "p#1", Content: "one", Metadata: map[string]any{xrag.MetaParentID: "p"}}}
	pipe := xrag.Pipeline{Loader: staticLoader{docs: docs}, Embedder: new(testEmbedder), Indexer: ix, State: kv.NewMemory(nil), Namespace: []string{"rag", "empty"}}
	_, err := durable.Run(ctx, log.NewMemory(), "index", func(c durable.Ctx) (xrag.PipelineStats, error) { return pipe.Run(c, xrag.BytesSource("p.txt", nil)) })
	if err != nil {
		t.Fatal(err)
	}
	pipe.Loader = staticLoader{docs: []xrag.Document{{ID: "p", Content: ""}}}
	pipe.Transformers = []xrag.Transformer{dropTransformer{}}
	_, err = durable.Run(ctx, log.NewMemory(), "index2", func(c durable.Ctx) (xrag.PipelineStats, error) { return pipe.Run(c, xrag.BytesSource("p.txt", nil)) })
	if err != nil {
		t.Fatal(err)
	}
	hits, err := ix.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0}, TopK: 10})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hits {
		if h.Document.ID == "p#1" {
			t.Fatalf("stale hit %+v", hits)
		}
	}
}

func TestPipelinePruneKeepsNewerGenerationChunks(t *testing.T) {
	ctx := context.Background()
	state := kv.NewMemory(nil)
	ns := []string{"rag", "fence"}
	putState := func(id string, generation int64) {
		sum := sha256.Sum256([]byte(id))
		key := "d" + hex.EncodeToString(sum[:12])
		raw, err := json.Marshal(map[string]any{"hash": "x", "id": id, "parent": "p", "generation": generation})
		if err != nil {
			t.Fatal(err)
		}
		if err := state.Put(ctx, ns, key, json.RawMessage(raw)); err != nil {
			t.Fatal(err)
		}
	}
	putState("p#old", 1)
	putState("p#new", 2)
	if err := state.Put(ctx, ns, "generation", map[string]any{"n": 0}); err != nil {
		t.Fatal(err)
	}
	ix := xrag.NewMemoryIndexer()
	if err := ix.Upsert(ctx, []xrag.Document{{ID: "p#old", Content: "old"}, {ID: "p#new", Content: "new"}}, [][]float32{{1, 0}, {1, 0}}); err != nil {
		t.Fatal(err)
	}
	pipe := xrag.Pipeline{Loader: staticLoader{docs: []xrag.Document{{ID: "p", Content: ""}}}, Transformers: []xrag.Transformer{dropTransformer{}}, Embedder: new(testEmbedder), Indexer: ix, State: state, Namespace: ns}
	_, err := durable.Run(ctx, log.NewMemory(), "index", func(c durable.Ctx) (xrag.PipelineStats, error) { return pipe.Run(c, xrag.BytesSource("p.txt", nil)) })
	if err != nil {
		t.Fatal(err)
	}
	hits, err := ix.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0}, TopK: 10})
	if err != nil {
		t.Fatal(err)
	}
	var oldSeen, newSeen bool
	for _, h := range hits {
		if h.Document.ID == "p#old" {
			oldSeen = true
		}
		if h.Document.ID == "p#new" {
			newSeen = true
		}
	}
	if oldSeen || !newSeen {
		t.Fatalf("hits %+v", hits)
	}
}

func TestPipelineRefreshesGenerationForUnchangedDocuments(t *testing.T) {
	ctx := context.Background()
	state := kv.NewMemory(nil)
	ns := []string{"rag", "refresh"}
	docs := []xrag.Document{{ID: "p#1", Content: "one", Metadata: map[string]any{xrag.MetaParentID: "p"}}}
	pipe := xrag.Pipeline{Loader: staticLoader{docs: docs}, Embedder: new(testEmbedder), Indexer: xrag.NewMemoryIndexer(), State: state, Namespace: ns}
	run := func(thread string) {
		_, err := durable.Run(ctx, log.NewMemory(), thread, func(c durable.Ctx) (xrag.PipelineStats, error) { return pipe.Run(c, xrag.BytesSource("p.txt", nil)) })
		if err != nil {
			t.Fatal(err)
		}
	}
	run("one")
	run("two")
	sum := sha256.Sum256([]byte("p#1"))
	it, err := state.Get(ctx, ns, "d"+hex.EncodeToString(sum[:12]))
	if err != nil {
		t.Fatal(err)
	}
	var st map[string]any
	if err := json.Unmarshal(it.Value, &st); err != nil {
		t.Fatal(err)
	}
	if st["generation"] != float64(2) {
		t.Fatalf("state %v", st)
	}
}

func TestPipelineReindexesTombstonedHashMatch(t *testing.T) {
	ctx := context.Background()
	state := kv.NewMemory(nil)
	ns := []string{"rag", "tombstone"}
	ix := xrag.NewMemoryIndexer()
	docs := []xrag.Document{{ID: "p#1", Content: "one", Metadata: map[string]any{xrag.MetaParentID: "p"}}}
	pipe := xrag.Pipeline{Loader: staticLoader{docs: docs}, Embedder: new(testEmbedder), Indexer: ix, State: state, Namespace: ns}
	run := func(thread string) {
		_, err := durable.Run(ctx, log.NewMemory(), thread, func(c durable.Ctx) (xrag.PipelineStats, error) { return pipe.Run(c, xrag.BytesSource("p.txt", nil)) })
		if err != nil {
			t.Fatal(err)
		}
	}
	run("one")
	sum := sha256.Sum256([]byte("p#1"))
	key := "d" + hex.EncodeToString(sum[:12])
	it, err := state.Get(ctx, ns, key)
	if err != nil {
		t.Fatal(err)
	}
	var st map[string]any
	if err := json.Unmarshal(it.Value, &st); err != nil {
		t.Fatal(err)
	}
	st["deleting"] = true
	if err := state.Put(ctx, ns, key, st); err != nil {
		t.Fatal(err)
	}
	if err := ix.Delete(ctx, []string{"p#1"}); err != nil {
		t.Fatal(err)
	}
	run("two")
	hits, err := ix.Retrieve(ctx, xrag.Query{Vector: []float32{1, 0}, TopK: 1})
	if err != nil || len(hits) != 1 {
		t.Fatalf("hits %+v err %v", hits, err)
	}
}
