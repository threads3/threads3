package memory

import (
	"context"
	"math"
	"sort"
	"sync"
)

// EmbedFunc embeds texts (one vector per text, any dimension).
type EmbedFunc func(ctx context.Context, texts []string) ([][]float32, error)

// Semantic wraps a Store so Search also ranks entries by meaning (design
// 21 T3): keyword matches and cosine similarity of embeddings are fused by
// reciprocal rank. Entry vectors are cached by content; any embedding
// failure falls back to the wrapped keyword search.
type Semantic struct {
	Store
	Embed EmbedFunc
	// MaxEntries bounds the entries compared per search (default 500).
	MaxEntries int

	mu    sync.Mutex
	cache map[string][]float32 // content → vector
}

// Search fuses keyword and semantic rankings.
func (s *Semantic) Search(ctx context.Context, query string, limit int) ([]Entry, error) {
	if limit <= 0 {
		limit = 10
	}
	kw, err := s.Store.Search(ctx, query, limit*3)
	if err != nil || s.Embed == nil || query == "" {
		return trim(kw, limit), err
	}
	all, err := s.Store.List(ctx, "")
	if err != nil {
		return trim(kw, limit), nil
	}
	max := s.MaxEntries
	if max <= 0 {
		max = 500
	}
	if len(all) > max {
		all = all[:max] // newest first
	}
	vecs, qv, err := s.vectors(ctx, query, all)
	if err != nil {
		return trim(kw, limit), nil
	}
	type cand struct {
		e     Entry
		score float64
	}
	sem := make([]cand, 0, len(all))
	for i, e := range all {
		if c := cosine(qv, vecs[i]); c > 0 {
			sem = append(sem, cand{e, c})
		}
	}
	sort.SliceStable(sem, func(i, j int) bool { return sem[i].score > sem[j].score })
	rrf := map[string]float64{}
	byID := map[string]Entry{}
	for i, e := range kw {
		rrf[e.ID] += 1 / float64(60+i+1)
		byID[e.ID] = e
	}
	for i, c := range sem {
		if i >= limit*3 {
			break
		}
		rrf[c.e.ID] += 1 / float64(60+i+1)
		byID[c.e.ID] = c.e
	}
	out := make([]Entry, 0, len(rrf))
	for id := range rrf {
		out = append(out, byID[id])
	}
	sort.SliceStable(out, func(i, j int) bool {
		if rrf[out[i].ID] != rrf[out[j].ID] {
			return rrf[out[i].ID] > rrf[out[j].ID]
		}
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return trim(out, limit), nil
}

// vectors embeds the query and the entries not cached yet (one request).
func (s *Semantic) vectors(ctx context.Context, query string, es []Entry) ([][]float32, []float32, error) {
	s.mu.Lock()
	if s.cache == nil {
		s.cache = map[string][]float32{}
	}
	texts := []string{query}
	for _, e := range es {
		if _, ok := s.cache[e.Content]; !ok {
			texts = append(texts, e.Content)
		}
	}
	s.mu.Unlock()
	got, err := s.Embed(ctx, texts)
	if err != nil || len(got) != len(texts) {
		if err == nil {
			err = context.DeadlineExceeded
		}
		return nil, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.cache) > 4096 {
		s.cache = map[string][]float32{} // bounded: start over
	}
	for i, t := range texts[1:] {
		s.cache[t] = got[i+1]
	}
	out := make([][]float32, len(es))
	for i, e := range es {
		out[i] = s.cache[e.Content]
	}
	return out, got[0], nil
}

func cosine(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

func trim(es []Entry, n int) []Entry {
	if len(es) > n {
		return es[:n]
	}
	return es
}
