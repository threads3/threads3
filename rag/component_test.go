package rag_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/rag"
	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/loadertest"
)

func TestComponentLoaderContract(t *testing.T) {
	loadertest.Run(t, rag.ComponentLoader{}, xrag.BytesSource("doc.md", []byte("# Title\n\nhello retrieval")), "hello retrieval")
}

func TestComponentLoaderUsesSourceURIForDocumentID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "notes.md")
	if err := os.WriteFile(path, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	docs, err := xrag.Seq(context.Background(), rag.ComponentLoader{}.Load(context.Background(), xrag.FileSource(path)))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || docs[0].ID != path {
		t.Fatalf("docs %+v err nil", docs)
	}
}

func TestIndexRetrieverFiltersDocumentMetadata(t *testing.T) {
	ix := &rag.Index{Store: kv.NewMemory(nil)}
	if _, err := ix.Add(context.Background(), rag.Document{ID: "one", Text: "apple", Metadata: map[string]any{"kind": "fruit"}}); err != nil {
		t.Fatal(err)
	}
	hits, err := rag.IndexRetriever{Index: ix}.Retrieve(context.Background(), xrag.Query{Text: "apple", Filter: map[string]any{"kind": "fruit"}, TopK: 5})
	if err != nil || len(hits) != 1 {
		t.Fatalf("hits %+v err %v", hits, err)
	}
	hits, err = rag.IndexRetriever{Index: ix}.Retrieve(context.Background(), xrag.Query{Text: "apple", Filter: map[string]any{"kind": "vehicle"}, TopK: 5})
	if err != nil || len(hits) != 0 {
		t.Fatalf("hits %+v err %v", hits, err)
	}
}

func TestComponentLoaderJSONLOpaqueURI(t *testing.T) {
	src := xrag.Source{URI: "opaque:items", Name: "items.jsonl", Open: xrag.BytesSource("items.jsonl", []byte("{\"text\":\"a\"}\n{\"text\":\"b\"}\n")).Open}
	docs, err := xrag.Seq(context.Background(), rag.ComponentLoader{}.Load(context.Background(), src))
	if err != nil || len(docs) != 2 {
		t.Fatalf("docs %+v err %v", docs, err)
	}
	if docs[1].ID != "opaque:items#2" || docs[1].Metadata["source"] != "opaque:items" {
		t.Fatalf("opaque identity %+v", docs[1])
	}
}

func TestIndexRetrieverMetadataJSONNumbersAndNull(t *testing.T) {
	ix := &rag.Index{Store: kv.NewMemory(nil)}
	if _, err := ix.Add(context.Background(), rag.Document{ID: "one", Text: "apple", Metadata: map[string]any{"n": 1}}); err != nil {
		t.Fatal(err)
	}
	hits, err := rag.IndexRetriever{Index: ix}.Retrieve(context.Background(), xrag.Query{Text: "apple", Filter: map[string]any{"n": 1}, TopK: 5})
	if err != nil || len(hits) != 1 {
		t.Fatalf("hits %+v err %v", hits, err)
	}
	hits, err = rag.IndexRetriever{Index: ix}.Retrieve(context.Background(), xrag.Query{Text: "apple", Filter: map[string]any{"missing": nil}, TopK: 5})
	if err != nil || len(hits) != 0 {
		t.Fatalf("null hits %+v err %v", hits, err)
	}
}

func TestIndexRetrieverFilteredSearchWithoutStore(t *testing.T) {
	_, err := rag.IndexRetriever{Index: &rag.Index{}}.Retrieve(context.Background(), xrag.Query{Text: "apple", Filter: map[string]any{"n": 1}})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestIndexRetrieverHybridFiltersBeforeTruncation(t *testing.T) {
	ix := &rag.Index{Store: kv.NewMemory(nil)}
	for i := 0; i < 30; i++ {
		if _, err := ix.Add(context.Background(), rag.Document{ID: string(rune('a' + i)), Text: "apple common", Metadata: map[string]any{"kind": "other"}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ix.Add(context.Background(), rag.Document{ID: "wanted", Text: "apple rare", Metadata: map[string]any{"kind": "fruit"}}); err != nil {
		t.Fatal(err)
	}
	hits, err := rag.IndexRetriever{Index: ix, Hybrid: true}.Retrieve(context.Background(), xrag.Query{Text: "apple rare", Filter: map[string]any{"kind": "fruit"}, TopK: 1, Hybrid: true})
	if err != nil || len(hits) != 1 || hits[0].Document.ID != "wanted#1" {
		t.Fatalf("hits %+v err %v", hits, err)
	}
}

func TestLoadJSONRejectsBlankAndJSONLInJSONFile(t *testing.T) {
	if docs, err := rag.LoadJSON("bad.json", []byte(" \n")); err == nil || docs != nil {
		t.Fatalf("blank docs %+v err %v", docs, err)
	}
	if docs, err := rag.LoadJSON("bad.json", []byte("{\"text\":\"a\"}\n{\"text\":\"b\"}\n")); err == nil || docs != nil {
		t.Fatalf("jsonl docs %+v err %v", docs, err)
	}
}

func TestIndexRetrieverHybridFiltersSourceMetadata(t *testing.T) {
	ix := &rag.Index{Store: kv.NewMemory(nil)}
	if _, err := ix.Add(context.Background(), rag.Document{ID: "one", Source: "a.md", Text: "apple", Metadata: map[string]any{"kind": "fruit"}}); err != nil {
		t.Fatal(err)
	}
	hits, err := rag.IndexRetriever{Index: ix, Hybrid: true}.Retrieve(context.Background(), xrag.Query{Text: "apple", Filter: map[string]any{"source": "a.md"}, TopK: 1, Hybrid: true})
	if err != nil || len(hits) != 1 {
		t.Fatalf("hits %+v err %v", hits, err)
	}
}

func TestComponentLoaderMergesSourceMetadata(t *testing.T) {
	src := xrag.BytesSource("note.txt", []byte("alpha"))
	src.Metadata = map[string]any{"tenant": "a", "source": "outer"}
	var docs []xrag.Document
	for d, err := range (rag.ComponentLoader{}).Load(context.Background(), src) {
		if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, d)
	}
	if len(docs) != 1 {
		t.Fatalf("docs %+v", docs)
	}
	if docs[0].Metadata["tenant"] != "a" {
		t.Fatalf("metadata %+v", docs[0].Metadata)
	}
	if docs[0].Metadata["source"] != "note.txt" {
		t.Fatalf("metadata %+v", docs[0].Metadata)
	}
}

func TestComponentLoaderErrorContract(t *testing.T) {
	want := errors.New("open failed")
	src := xrag.Source{Name: "bad.txt", Open: func(context.Context) (io.ReadCloser, error) { return nil, want }}
	loadertest.RunError(t, rag.ComponentLoader{}, src, want)
}

func TestComponentLoaderUppercaseJSONL(t *testing.T) {
	src := xrag.BytesSource("records.JSONL", []byte("{\"text\":\"one\"}\n{\"text\":\"two\"}\n"))
	var n int
	for _, err := range (rag.ComponentLoader{}).Load(context.Background(), src) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n != 2 {
		t.Fatalf("documents %d", n)
	}
}

func TestComponentLoaderNameControlsJSONFormat(t *testing.T) {
	src := xrag.Source{URI: "object.JSONL", Name: "item.json", Open: xrag.BytesSource("item.json", []byte("{\n  \"text\": \"pretty\"\n}\n")).Open}
	docs, err := xrag.Seq(context.Background(), rag.ComponentLoader{}.Load(context.Background(), src))
	if err != nil || len(docs) != 1 {
		t.Fatalf("docs %+v err %v", docs, err)
	}
	if docs[0].ID != "object.JSONL" || docs[0].Metadata["source"] != "object.JSONL" {
		t.Fatalf("doc %+v", docs[0])
	}
}
