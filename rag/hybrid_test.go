package rag_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/rag"
	"github.com/threads3/threads3/tool"
)

func TestSearchHybridAndTool(t *testing.T) {
	ctx := context.Background()
	ix := &rag.Index{Store: kvstore.NewMemory(nil)}
	_, err := ix.Add(ctx,
		rag.Document{ID: "go-guide", Title: "Go Concurrency", Text: "Goroutines and channels coordinate concurrent pipelines cleanly."},
		rag.Document{ID: "sql-guide", Title: "SQLite WAL", Text: "Write-ahead logging enables concurrent readers alongside a single writer."},
		rag.Document{ID: "zh-guide", Title: "中文检索", Text: "混合检索结合了向量语义召回和关键词 BM25 精排。"},
	)
	if err != nil {
		t.Fatal(err)
	}

	hits, err := ix.SearchHybrid(ctx, "channels goroutines", 2, nil)
	if err != nil || len(hits) == 0 || hits[0].DocID != "go-guide" {
		t.Fatalf("hybrid english: %+v %v", hits, err)
	}
	zhHits, err := ix.SearchHybrid(ctx, "混合检索 BM25", 2, nil)
	if err != nil || len(zhHits) == 0 || zhHits[0].DocID != "zh-guide" {
		t.Fatalf("hybrid cjk: %+v %v", zhHits, err)
	}

	st := rag.SearchTool(ix, rag.ToolConfig{Hybrid: true})
	res, err := st.Execute(ctx, tool.Call{Input: json.RawMessage(`{"query":"WAL writer","k":1}`)})
	if err != nil || res.IsError || !strings.Contains(res.Content[0].Text, "SQLite WAL") {
		t.Fatalf("hybrid tool: %+v %v", res, err)
	}
}
