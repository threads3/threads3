package rag_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/schema"
	xrag "github.com/threads3/threads3/x/rag"
)

func writeFile(path, text string) error {
	return os.WriteFile(filepath.Clean(path), []byte(text), 0o600)
}

func TestLLMRerankerOrdersScores(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: `[0.1,0.9]`}}}}}})
	hits, err := (xrag.LLMReranker{Model: m}).Rerank(context.Background(), "q", []xrag.Hit{{Document: xrag.Document{ID: "a"}}, {Document: xrag.Document{ID: "b"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].Document.ID != "b" || hits[0].Score != .9 {
		t.Fatalf("%+v", hits)
	}
}

func TestDirectoryLoader(t *testing.T) {
	dir := t.TempDir()
	if err := writeFile(dir+"/a.md", "alpha"); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(dir+"/b.bin", "beta"); err != nil {
		t.Fatal(err)
	}
	docs, err := xrag.Seq(context.Background(), xrag.DirectoryLoader{}.Load(context.Background(), xrag.Source{URI: dir}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || docs[0].Content != "alpha" {
		t.Fatalf("%+v", docs)
	}
}

func TestDirectoryLoaderSkipsSymlinks(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.md")
	if err := writeFile(outside, "secret"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "linked.md")); err != nil {
		t.Skipf("symlink: %v", err)
	}
	docs, err := xrag.Seq(context.Background(), xrag.DirectoryLoader{}.Load(context.Background(), xrag.Source{URI: dir}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 0 {
		t.Fatalf("%+v", docs)
	}
}
