package qdrant

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

type fakeQdrant struct {
	mu     sync.Mutex
	points map[string]map[string]any
}

func (f *fakeQdrant) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.points == nil {
		f.points = map[string]map[string]any{}
	}
	write := func(v any) { w.Header().Set("Content-Type", "application/json"); _ = json.NewEncoder(w).Encode(v) }
	switch {
	case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/collections/c"):
		if strings.HasSuffix(r.URL.Path, "/points") {
			var body struct {
				Points []struct {
					ID      string         `json:"id"`
					Vector  []float32      `json:"vector"`
					Payload map[string]any `json:"payload"`
				} `json:"points"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			for _, p := range body.Points {
				f.points[p.ID] = map[string]any{"vector": p.Vector, "payload": p.Payload}
			}
			write(map[string]any{"result": true})
			return
		}
		write(map[string]any{"result": true})
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/points/delete"):
		var body struct {
			Points []string `json:"points"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		for _, id := range body.Points {
			delete(f.points, id)
		}
		write(map[string]any{"result": true})
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/points/search"):
		var body struct {
			Vector []float32 `json:"vector"`
			Limit  int       `json:"limit"`
			Filter struct {
				Must []struct {
					Key   string `json:"key"`
					Match struct {
						Value any `json:"value"`
					} `json:"match"`
				} `json:"must"`
			} `json:"filter"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		type row struct {
			Score   float64        `json:"score"`
			Payload map[string]any `json:"payload"`
			score   float64
		}
		var rows []row
		for _, p := range f.points {
			payload := p["payload"].(map[string]any)
			ok := true
			for _, cond := range body.Filter.Must {
				key := strings.TrimPrefix(cond.Key, "metadata.")
				meta, _ := payload["metadata"].(map[string]any)
				if meta[key] != cond.Match.Value {
					ok = false
				}
			}
			if !ok {
				continue
			}
			score := cosine(body.Vector, p["vector"].([]float32))
			rows = append(rows, row{Score: score, Payload: payload, score: score})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].score > rows[j].score })
		if body.Limit > 0 && len(rows) > body.Limit {
			rows = rows[:body.Limit]
		}
		write(map[string]any{"result": rows})
	default:
		http.NotFound(w, r)
	}
}

func cosine(a, b []float32) float64 {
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

func TestStoreContract(t *testing.T) {
	server := httptest.NewServer(&fakeQdrant{})
	defer server.Close()
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		s := &Store{BaseURL: server.URL, Collection: "c", Dim: dim}
		if err := s.Ensure(context.Background()); err != nil {
			return nil, nil, err
		}
		if err := s.Ensure(context.Background()); err != nil {
			return nil, nil, err
		}
		return s, s, nil
	})
}

func TestStoreContractLive(t *testing.T) {
	base := os.Getenv("THREADS3_QDRANT_URL")
	if base == "" {
		t.Skip("THREADS3_QDRANT_URL not set")
	}
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		s := &Store{BaseURL: base, Collection: fmt.Sprintf("contract_%d", time.Now().UnixNano()), Dim: dim}
		if err := s.Ensure(context.Background()); err != nil {
			return nil, nil, err
		}
		if err := s.Ensure(context.Background()); err != nil {
			return nil, nil, err
		}
		return s, s, nil
	})
}
