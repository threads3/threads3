package rag_test

import (
	"context"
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
