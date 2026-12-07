package rag

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/threads3/threads3/kv"
)

// SearchHybrid combines semantic/store retrieval with lexical BM25 scoring
// over the index's chunks via Reciprocal Rank Fusion (RRF). It returns the
// top k hits (k ≤ 0 defaults to 5).
func (ix *Index) SearchHybrid(ctx context.Context, query string, k int, filter map[string]any) ([]Hit, error) {
	if err := ix.check(ctx); err != nil {
		return nil, err
	}
	if k <= 0 {
		k = 5
	}
	// 1. Semantic / store-native ranked hits.
	storeFilter, metaFilter := splitMetadataFilter(filter)
	semK := max(k*4, 20)
	semHits, err := ix.Search(ctx, query, semK, storeFilter)
	if err != nil {
		return nil, err
	}

	// 2. Gather corpus chunks matching filter for BM25 ranking.
	qTerms := Tokenize(query)
	semHits = filterHitMetadata(semHits, metaFilter)
	if len(qTerms) == 0 {
		if len(semHits) > k {
			semHits = semHits[:k]
		}
		return semHits, nil
	}
	allItems, err := ix.Store.Search(ctx, kv.Query{Prefix: ix.ns(), Filter: storeFilter, Limit: 2000})
	if err != nil {
		return nil, err
	}
	type docEntry struct {
		key   string
		chunk Chunk
		tf    map[string]int
		len   int
	}
	docs := make([]docEntry, 0, len(allItems))
	df := map[string]int{}
	totalLen := 0
	for _, it := range allItems {
		var c Chunk
		if err := json.Unmarshal(it.Value, &c); err != nil {
			continue
		}
		if !metadataMatch(chunkMetadata(c), metaFilter) {
			continue
		}
		toks := Tokenize(c.Title + " " + c.Text)
		tf := map[string]int{}
		for _, tok := range toks {
			tf[tok]++
		}
		for tok := range tf {
			df[tok]++
		}
		totalLen += len(toks)
		docs = append(docs, docEntry{key: chunkKey(c), chunk: c, tf: tf, len: len(toks)})
	}
	nDocs := float64(len(docs))
	avgLen := 0.0
	if len(docs) > 0 {
		avgLen = float64(totalLen) / nDocs
	}
	type scoredDoc struct {
		key   string
		chunk Chunk
		score float64
	}
	bm25Ranked := make([]scoredDoc, 0, len(docs))
	for _, d := range docs {
		var s float64
		for _, qt := range qTerms {
			tf := d.tf[qt]
			if tf == 0 {
				continue
			}
			idf := BM25IDF(nDocs, float64(df[qt]))
			s += BM25Term(idf, float64(tf), float64(d.len), avgLen)
		}
		if s > 0 {
			bm25Ranked = append(bm25Ranked, scoredDoc{key: d.key, chunk: d.chunk, score: s})
		}
	}
	sort.Slice(bm25Ranked, func(i, j int) bool {
		if bm25Ranked[i].score != bm25Ranked[j].score {
			return bm25Ranked[i].score > bm25Ranked[j].score
		}
		return bm25Ranked[i].key < bm25Ranked[j].key
	})

	// 3. Reciprocal Rank Fusion over semantic and BM25 rankings.
	fused := map[string]*Hit{}
	addRank := func(key string, c Chunk, rank int) {
		h, ok := fused[key]
		if !ok {
			h = &Hit{Chunk: c}
			fused[key] = h
		}
		h.Score += RRF(rank)
	}
	for i, h := range semHits {
		addRank(chunkKey(h.Chunk), h.Chunk, i)
	}
	for i, d := range bm25Ranked {
		addRank(d.key, d.chunk, i)
	}

	out := make([]Hit, 0, len(fused))
	for _, h := range fused {
		out = append(out, *h)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return chunkKey(out[i].Chunk) < chunkKey(out[j].Chunk)
	})
	if len(out) > k {
		out = out[:k]
	}
	return out, nil
}

func chunkKey(c Chunk) string {
	return fmt.Sprintf("%s#%d", c.DocID, c.N)
}

func chunkMetadata(c Chunk) map[string]any {
	meta := map[string]any{}
	for k, v := range c.Metadata {
		meta[k] = v
	}
	if c.Source != "" {
		meta["source"] = c.Source
	}
	if c.Title != "" {
		meta["title"] = c.Title
	}
	return meta
}

func splitMetadataFilter(filter map[string]any) (storeFilter, metaFilter map[string]any) {
	for k, v := range filter {
		if rest, ok := strings.CutPrefix(k, "metadata."); ok {
			if metaFilter == nil {
				metaFilter = map[string]any{}
			}
			metaFilter[rest] = v
		} else {
			if storeFilter == nil {
				storeFilter = map[string]any{}
			}
			storeFilter[k] = v
		}
	}
	return storeFilter, metaFilter
}

func filterHitMetadata(hits []Hit, filter map[string]any) []Hit {
	if len(filter) == 0 {
		return hits
	}
	out := hits[:0]
	for _, h := range hits {
		if metadataMatch(chunkMetadata(h.Chunk), filter) {
			out = append(out, h)
		}
	}
	return out
}
