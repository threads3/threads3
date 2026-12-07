package gcs

import (
	"context"
	xrag "github.com/threads3/threads3/x/rag"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLoad(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.EscapedPath(), "dir%2Fobj.txt") {
			t.Errorf("path %s", r.URL.EscapedPath())
		}
		w.Write([]byte("hello"))
	}))
	defer srv.Close()
	docs, err := xrag.Seq(context.Background(), Loader{Token: "k", BaseURL: srv.URL}.Load(context.Background(), xrag.Source{URI: "gs://b/dir/obj.txt"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || docs[0].Content != "hello" {
		t.Fatalf("%+v", docs)
	}
}
