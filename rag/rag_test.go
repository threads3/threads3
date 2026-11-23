package rag_test

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/rag"
	"github.com/threads3/threads3/tool"
)

func write(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoaders(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "guide.md", "intro\n# Refunds\nRefunds take 5 days.")
	write(t, dir, "page.html", "<html><title>Shipping</title><script>x()</script><p>Ships in 2 days</p></html>")
	write(t, dir, "faq.csv", "question,answer\nCan I return?,Yes within 30 days\nGift wrap?,No")
	write(t, dir, "items.json", `[{"title":"A","text":"alpha","tag":"x"},{"n":1}]`)
	write(t, dir, "log.jsonl", "{\"content\":\"one\"}\n{\"content\":\"two\"}\n")
	write(t, dir, ".hidden/secret.md", "nope")
	write(t, dir, "image.png", "\x89PNG")
	docs, err := rag.LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]rag.Document{}
	for _, d := range docs {
		byID[filepath.Base(d.ID)] = d
	}
	if len(docs) != 8 {
		t.Fatalf("%d documents: %v", len(docs), byID)
	}
	if d := byID["guide.md"]; d.Title != "Refunds" {
		t.Fatalf("markdown title: %+v", d)
	}
	if d := byID["page.html"]; d.Title != "Shipping" || strings.Contains(d.Text, "x()") || !strings.Contains(d.Text, "Ships in 2 days") {
		t.Fatalf("html: %+v", d)
	}
	if d := byID["faq.csv#1"]; d.Text != "question: Can I return?\nanswer: Yes within 30 days" {
		t.Fatalf("csv: %q", d.Text)
	}
	if d := byID["items.json#1"]; d.Text != "alpha" || d.Title != "A" || d.Metadata["tag"] != "x" {
		t.Fatalf("json item: %+v", d)
	}
	if d := byID["items.json#2"]; !strings.Contains(d.Text, `"n": 1`) {
		t.Fatalf("json fallback: %+v", d)
	}
	if d := byID["log.jsonl#2"]; d.Text != "two" {
		t.Fatalf("jsonl: %+v", d)
	}
	if _, err := rag.LoadFile(filepath.Join(dir, "image.png")); err == nil {
		t.Fatal("png has no loader")
	}
	md, _ := rag.LoadDir(dir, "*.md")
	if len(md) != 1 {
		t.Fatalf("pattern: %d", len(md))
	}
}

func TestSplitterKeepsChunksBoundedAndOverlapping(t *testing.T) {
	para := strings.Repeat("Refunds are processed within five business days. ", 8)
	text := para + "\n\n" + strings.Repeat("退款会在五个工作日内处理。", 30) + "\n\n" + strings.Repeat("x", 450)
	s := rag.Splitter{Size: 200, Overlap: 30}
	chunks := s.Split(text)
	if len(chunks) < 4 {
		t.Fatalf("chunks: %d", len(chunks))
	}
	for i, c := range chunks {
		if n := utf8.RuneCountInString(c); n > 200+30+1 {
			t.Fatalf("chunk %d has %d runes", i, n)
		}
		if !utf8.ValidString(c) {
			t.Fatalf("chunk %d is not valid UTF-8", i)
		}
	}
	if !strings.HasSuffix(strings.Fields(chunks[0])[len(strings.Fields(chunks[0]))-1], "days.") {
		t.Fatalf("first chunk should end at a sentence: %q", chunks[0])
	}
	if got := (rag.Splitter{Size: 50, Overlap: -1}).Split("short text"); len(got) != 1 || got[0] != "short text" {
		t.Fatalf("short: %v", got)
	}
}

func TestIndexSearchReplaceDeleteAndTool(t *testing.T) {
	ctx := context.Background()
	ix := &rag.Index{Store: kvstore.NewMemory(nil), Splitter: rag.Splitter{Size: 120, Overlap: -1}}
	n, err := ix.Add(ctx,
		rag.Document{ID: "refunds", Title: "Refund policy", Source: "docs/refunds.md", Text: "Refunds are paid back within five business days to the original card."},
		rag.Document{ID: "shipping", Title: "Shipping", Source: "docs/shipping.md", Text: "Orders ship within two days. Express shipping costs extra."})
	if err != nil || n != 2 {
		t.Fatalf("add: %d %v", n, err)
	}
	hits, err := ix.Search(ctx, "how long do refunds take", 1, nil)
	if err != nil || len(hits) != 1 || hits[0].DocID != "refunds" {
		t.Fatalf("search: %+v %v", hits, err)
	}
	// re-adding replaces the document's chunks
	if _, err := ix.Add(ctx, rag.Document{ID: "refunds", Title: "Refund policy", Text: "Refunds now take ten days."}); err != nil {
		t.Fatal(err)
	}
	hits, _ = ix.Search(ctx, "refunds", 10, map[string]any{"doc_id": "refunds"})
	if len(hits) != 1 || !strings.Contains(hits[0].Text, "ten days") {
		t.Fatalf("after replace: %+v", hits)
	}
	// the tool cites numbered passages
	tl := rag.SearchTool(ix, rag.ToolConfig{})
	res, err := tl.Execute(ctx, tool.Call{Input: []byte(`{"query":"express shipping"}`)})
	if err != nil || res.IsError || !strings.Contains(res.Content[0].Text, "[1] Shipping — docs/shipping.md") {
		t.Fatalf("tool: %+v %v", res, err)
	}
	if err := ix.Delete(ctx, "shipping"); err != nil {
		t.Fatal(err)
	}
	if hits, _ := ix.Search(ctx, "shipping", 5, map[string]any{"doc_id": "shipping"}); len(hits) != 0 {
		t.Fatalf("after delete: %+v", hits)
	}
	if _, err := (&rag.Index{}).Search(ctx, "x", 1, nil); err == nil {
		t.Fatal("an index without a store must fail")
	}
}

// conceptEmb embeds texts by topic words, so a paraphrase finds its chunk.
type conceptEmb struct{}

func (conceptEmb) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		t = strings.ToLower(t)
		v := []float32{0, 0, 0.01}
		if strings.Contains(t, "refund") || strings.Contains(t, "money back") {
			v[0] = 1
		}
		if strings.Contains(t, "ship") || strings.Contains(t, "delivery") {
			v[1] = 1
		}
		out[i] = v
	}
	return out, nil
}

func TestIndexSemanticSearchUsesTheStoreEmbedder(t *testing.T) {
	ctx := context.Background()
	ix := &rag.Index{Store: kvstore.NewMemory(&kvstore.Index{Embed: conceptEmb{}})}
	if _, err := ix.Add(ctx,
		rag.Document{ID: "r", Text: "Refunds are paid within five days."},
		rag.Document{ID: "s", Text: "Orders ship within two days."}); err != nil {
		t.Fatal(err)
	}
	hits, err := ix.Search(ctx, "when is the delivery", 1, nil)
	if err != nil || len(hits) != 1 || hits[0].DocID != "s" {
		t.Fatalf("semantic: %+v %v", hits, err)
	}
	if hits, _ := ix.Search(ctx, "can I get my money back", 1, nil); len(hits) != 1 || hits[0].DocID != "r" {
		t.Fatalf("semantic: %+v", hits)
	}
}

func TestDOCXLoader(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, _ := zw.Create("word/document.xml")
	_, _ = w.Write([]byte(`<w:document xmlns:w="w"><w:body>` +
		`<w:p><w:pPr><w:pStyle w:val="Heading1"/></w:pPr><w:r><w:t>Refunds</w:t></w:r></w:p>` +
		`<w:p><w:r><w:t>Paid within five days.</w:t></w:r></w:p>` +
		`<w:tbl><w:tr><w:tc><w:p><w:r><w:t>plan</w:t></w:r></w:p></w:tc><w:tc><w:p><w:r><w:t>days</w:t></w:r></w:p></w:tc></w:tr></w:tbl>` +
		`</w:body></w:document>`))
	zw.Close()
	docs, err := rag.Loaders[".docx"]("policy.docx", buf.Bytes())
	if err != nil || len(docs) != 1 {
		t.Fatalf("%v %v", docs, err)
	}
	if want := "# Refunds\nPaid within five days.\nplan | days"; docs[0].Text != want {
		t.Fatalf("text %q", docs[0].Text)
	}
	if _, err := rag.ExtractDOCX([]byte("not a zip")); !errors.Is(err, rag.ErrNotDOCX) {
		t.Fatalf("err %v", err)
	}
}

func TestIndexReplaceDeleteAndEdgeCases(t *testing.T) {
	ctx := context.Background()
	st := kvstore.NewMemory(nil)
	ix := &rag.Index{Store: st}

	// Missing directory / file returns an error.
	if _, err := rag.LoadFile(filepath.Join(t.TempDir(), "missing.txt")); err == nil {
		t.Fatal("expected error for missing file")
	}
	if _, err := rag.LoadDir(filepath.Join(t.TempDir(), "missing-dir")); err == nil {
		t.Fatal("expected error for missing dir")
	}

	// Empty document produces no chunks and does not fail.
	if n, err := ix.Add(ctx, rag.Document{ID: "empty", Text: "   "}); err != nil || n != 0 {
		t.Fatalf("add empty doc: n=%d err=%v", n, err)
	}

	// Adding with the same ID replaces old chunks completely.
	if _, err := ix.Add(ctx, rag.Document{ID: "doc1", Title: "V1", Text: "old zebra content"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ix.Add(ctx, rag.Document{ID: "doc1", Title: "V2", Text: "new giraffe content"}); err != nil {
		t.Fatal(err)
	}
	hits, err := ix.Search(ctx, "zebra", 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("old chunks lingered after replace: %+v", hits)
	}
	hits, err = ix.Search(ctx, "giraffe", 5, nil)
	if err != nil || len(hits) != 1 || hits[0].Title != "V2" {
		t.Fatalf("expected replaced doc hit: %v %+v", err, hits)
	}

	// Deleting removes all chunks; deleting again is a safe no-op.
	if err := ix.Delete(ctx, "doc1"); err != nil {
		t.Fatal(err)
	}
	if err := ix.Delete(ctx, "doc1"); err != nil {
		t.Fatalf("second delete failed: %v", err)
	}
	hits, err = ix.Search(ctx, "giraffe", 5, nil)
	if err != nil || len(hits) != 0 {
		t.Fatalf("deleted doc still returned: %v %+v", err, hits)
	}
}
