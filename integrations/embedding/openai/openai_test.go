package openai_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/integrations/embedding/openai"
)

func TestEmbedBatchesAndOrdersByIndex(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/embeddings" || r.Header.Get("Authorization") != "Bearer k" {
			http.Error(w, "bad request", 400)
			return
		}
		var body struct {
			Input []string `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		type item struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		}
		var data []item
		for i := len(body.Input) - 1; i >= 0; i-- { // out of order on purpose
			data = append(data, item{Index: i, Embedding: []float32{float32(len(body.Input[i]))}})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()
	e, err := openai.New(openai.Config{APIKey: "k", BaseURL: srv.URL + "/v1/", Model: "m", BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	vs, err := e.Embed(context.Background(), []string{"a", "bb", "ccc"})
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 3 || vs[0][0] != 1 || vs[1][0] != 2 || vs[2][0] != 3 || calls.Load() != 2 {
		t.Fatalf("vectors %v, calls %d", vs, calls.Load())
	}
}

func TestEmbedReportsHTTPErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"message":"invalid model"}}`, 404)
	}))
	defer srv.Close()
	e, _ := openai.New(openai.Config{BaseURL: srv.URL, Model: "nope"})
	if _, err := e.Embed(context.Background(), []string{"x"}); err == nil {
		t.Fatal("expected an error")
	}
	if _, err := openai.New(openai.Config{}); err == nil {
		t.Fatal("model is required")
	}
}
