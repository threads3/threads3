package github

import (
	"context"
	xrag "github.com/threads3/threads3/x/rag"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLoadFile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/contents/a.txt") && strings.Contains(r.Header.Get("accept"), "raw") {
			w.Write([]byte("hello"))
			return
		}
		w.Write([]byte(`{"type":"file","path":"a.txt"}`))
	}))
	defer srv.Close()
	docs, err := xrag.Seq(context.Background(), Loader{APIBase: srv.URL}.Load(context.Background(), xrag.Source{URI: "github://o/r/a.txt"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || docs[0].Content != "hello" {
		t.Fatalf("%+v", docs)
	}
}
