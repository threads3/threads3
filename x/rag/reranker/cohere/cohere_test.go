package cohere

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
)

func TestRerank(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/rerank" {
			t.Errorf("path %s", r.URL.Path)
		}
		rows := []map[string]any{{"index": 1, "relevance_score": 0.9}, {"index": 0, "relevance_score": 0.1}}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": rows})
	}))
	defer srv.Close()
	hits, err := (&Reranker{APIKey: "k", BaseURL: srv.URL, Model: "m"}).Rerank(context.Background(), "q", []xrag.Hit{{Document: xrag.Document{ID: "a"}}, {Document: xrag.Document{ID: "b"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].Document.ID != "b" || hits[0].Score != .9 {
		t.Fatalf("%+v", hits)
	}
}
