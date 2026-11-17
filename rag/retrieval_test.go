package rag_test

import (
	"math"
	"slices"
	"testing"

	"github.com/threads3/framework/rag"
)

func TestRetrievalAtoms(t *testing.T) {
	if got := rag.Tokenize("退款政策 Refund-Policy 2024 中"); !slices.Equal(got, []string{"退款", "款政", "政策", "refund", "policy", "2024", "中"}) {
		t.Fatalf("tokenize: %q", got)
	}
	idf := rag.BM25IDF(10, 1)
	if rare, common := idf, rag.BM25IDF(10, 9); rare <= common {
		t.Fatalf("idf: rare %v common %v", rare, common)
	}
	if short, long := rag.BM25Term(idf, 1, 5, 10), rag.BM25Term(idf, 1, 20, 10); short <= long {
		t.Fatalf("length normalization: %v %v", short, long)
	}
	max := rag.BM25Max([]string{"a", "b", "a"}, 10, func(string) float64 { return 1 })
	if math.Abs(max-2*idf*(rag.BM25K1+1)) > 1e-9 {
		t.Fatalf("bound counts distinct terms: %v", max)
	}
	if got := rag.WeightedFusion(0.8, 2*max, max, 0.7); math.Abs(got-(0.7*0.8+0.3)) > 1e-9 {
		t.Fatalf("weighted fusion clamps keyword evidence: %v", got)
	}
	if rag.RRF(0) <= rag.RRF(1) || !rag.HitAt(3, 3) || rag.HitAt(0, 5) || rag.ReciprocalRank(4) != 0.25 || rag.ReciprocalRank(0) != 0 {
		t.Fatal("rank metrics")
	}
}

func TestChunkParagraphs(t *testing.T) {
	text := "第一段内容。\n\n第二段内容比较长。它有两句话。\n\n第三段。"
	got := rag.ChunkParagraphs(text, 12, 0)
	if len(got) < 2 || got[0] != "第一段内容。" {
		t.Fatalf("chunks: %q", got)
	}
	for _, c := range got {
		if len([]rune(c)) > 12 {
			t.Fatalf("chunk over size: %q", c)
		}
	}
}
