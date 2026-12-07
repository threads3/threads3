package notion

import (
	"context"
	xrag "github.com/threads3/threads3/x/rag"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLoad(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("authorization") != "Bearer k" {
			t.Errorf("auth")
		}
		w.Write([]byte(`{"results":[{"type":"paragraph","paragraph":{"rich_text":[{"plain_text":"hello"}]},"has_children":false}],"has_more":false}`))
	}))
	defer srv.Close()
	docs, err := xrag.Seq(context.Background(), Loader{Token: "k", BaseURL: srv.URL}.Load(context.Background(), xrag.Source{URI: "notion://p"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || docs[0].Content != "hello" {
		t.Fatalf("%+v", docs)
	}
}
