package milvus

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"sort"
	"sync"
	"testing"
	"time"

	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

type fakeMilvus struct {
	mu   sync.Mutex
	rows map[string]map[string]any
}

func (f *fakeMilvus) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rows == nil {
		f.rows = map[string]map[string]any{}
	}
	write := func(data any) { _ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": data}) }
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	switch r.URL.Path {
	case "/v2/vectordb/collections/create":
		write(map[string]any{})
	case "/v2/vectordb/collections/has":
		write(map[string]any{"has": false})
	case "/v2/vectordb/collections/get_load_state":
		write(map[string]any{"loadState": "LoadStateLoaded"})
	case "/v2/vectordb/entities/upsert":
		for _, row := range body["data"].([]any) {
			m := row.(map[string]any)
			f.rows[m["id"].(string)] = m
		}
		write(map[string]any{})
	case "/v2/vectordb/entities/delete":
		re := regexp.MustCompile(`"([^"]+)"`)
		for _, m := range re.FindAllStringSubmatch(body["filter"].(string), -1) {
			delete(f.rows, m[1])
		}
		write(map[string]any{})
	case "/v2/vectordb/entities/search":
		var vec []float32
		for _, x := range body["data"].([]any)[0].([]any) {
			vec = append(vec, float32(x.(float64)))
		}
		filter, _ := body["filter"].(string)
		type row struct {
			ID       string  `json:"id"`
			Distance float64 `json:"distance"`
			Document string  `json:"document"`
			score    float64
		}
		var rows []row
		for _, m := range f.rows {
			if filter != "" {
				re := regexp.MustCompile(`metadata\["([^"]+)"\] == "([^"]+)"`)
				mm := re.FindStringSubmatch(filter)
				meta, _ := m["metadata"].(map[string]any)
				if len(mm) == 3 && meta[mm[1]] != mm[2] {
					continue
				}
			}
			var rv []float32
			for _, x := range m["vector"].([]any) {
				rv = append(rv, float32(x.(float64)))
			}
			score := cosine(vec, rv)
			rows = append(rows, row{ID: m["id"].(string), Distance: score, Document: m["document"].(string), score: score})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].score > rows[j].score })
		limit := int(body["limit"].(float64))
		if len(rows) > limit {
			rows = rows[:limit]
		}
		write(rows)
	default:
		http.NotFound(w, r)
	}
}
func cosine(a, b []float32) float64 {
	var d, aa, bb float64
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		d += x * y
		aa += x * x
		bb += y * y
	}
	if aa == 0 || bb == 0 {
		return 0
	}
	return d / math.Sqrt(aa*bb)
}

func TestStoreContract(t *testing.T) {
	server := httptest.NewServer(&fakeMilvus{})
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
	base := os.Getenv("THREADS3_MILVUS_URL")
	if base == "" {
		t.Skip("THREADS3_MILVUS_URL not set")
	}
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		s := &Store{BaseURL: base, Token: "root:Milvus", Collection: fmt.Sprintf("rag_contract_%d", time.Now().UnixNano()), Dim: dim}
		if err := s.Ensure(context.Background()); err != nil {
			return nil, nil, err
		}
		if err := s.Ensure(context.Background()); err != nil {
			return nil, nil, err
		}
		return s, s, nil
	})
}
