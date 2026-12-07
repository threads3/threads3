package rag

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"
)

// MemoryIndexer is the reference in-memory Indexer and Retriever. It is
// intended for tests, small local indexes and the component contract.
type MemoryIndexer struct {
	mu   sync.RWMutex
	docs map[string]Document
	vecs map[string][]float32
}

// NewMemoryIndexer returns an empty in-memory index.
func NewMemoryIndexer() *MemoryIndexer {
	return &MemoryIndexer{docs: map[string]Document{}, vecs: map[string][]float32{}}
}

// Upsert implements Indexer.
func (m *MemoryIndexer) Upsert(_ context.Context, docs []Document, vecs [][]float32) error {
	if len(docs) != len(vecs) {
		return errors.New("rag: document/vector count mismatch")
	}
	for _, d := range docs {
		if d.ID == "" {
			return errors.New("rag: document without id")
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, d := range docs {
		m.docs[d.ID] = d
		m.vecs[d.ID] = append([]float32(nil), vecs[i]...)
	}
	return nil
}

// Delete implements Indexer.
func (m *MemoryIndexer) Delete(_ context.Context, ids []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		delete(m.docs, id)
		delete(m.vecs, id)
	}
	return nil
}

// Retrieve implements Retriever.
func (m *MemoryIndexer) Retrieve(_ context.Context, q Query) ([]Hit, error) {
	k := q.TopK
	if k <= 0 {
		k = 10
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Hit, 0, len(m.docs))
	for id, d := range m.docs {
		if !matchFilter(d.Metadata, q.Filter) {
			continue
		}
		var score float64
		if len(q.Vector) != 0 {
			score = cosine(q.Vector, m.vecs[id])
		}
		if q.Text != "" {
			lex := lexical(q.Text, d.Content)
			if len(q.Vector) == 0 && lex == 0 {
				continue
			}
			if q.Hybrid {
				score += lex
			} else if len(q.Vector) == 0 {
				score = lex
			}
		}
		out = append(out, Hit{Document: d, Score: score})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].Document.ID < out[j].Document.ID
	})
	if len(out) > k {
		out = out[:k]
	}
	return out, nil
}

func matchFilter(meta, filter map[string]any) bool {
	for k, want := range filter {
		got, ok := meta[k]
		if !ok {
			return false
		}
		graw, gerr := json.Marshal(got)
		wraw, werr := json.Marshal(want)
		if gerr != nil || werr != nil || !reflect.DeepEqual(graw, wraw) {
			return false
		}
	}
	return true
}

func cosine(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, aa, bb float64
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		dot += x * y
		aa += x * x
		bb += y * y
	}
	if aa == 0 || bb == 0 {
		return 0
	}
	return dot / math.Sqrt(aa*bb)
}

func lexical(q, text string) float64 {
	if q == "" || text == "" {
		return 0
	}
	terms := strings.Fields(strings.ToLower(q))
	lt := strings.ToLower(text)
	var hit int
	for _, term := range terms {
		if strings.Contains(lt, term) {
			hit++
		}
	}
	return float64(hit) / float64(len(terms))
}
