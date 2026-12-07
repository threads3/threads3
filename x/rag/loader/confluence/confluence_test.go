package confluence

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
		if !strings.Contains(r.URL.Path, "/wiki/rest/api/content/42") {
			t.Errorf("path %s", r.URL.Path)
		}
		w.Write([]byte(`{"id":"42","title":"T","body":{"export_view":{"value":"<p>Hello <b>world</b></p>"}}}`))
	}))
	defer srv.Close()
	docs, err := xrag.Seq(context.Background(), Loader{BaseURL: srv.URL}.Load(context.Background(), xrag.Source{URI: "confluence://42"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || docs[0].Content != "Hello world" {
		t.Fatalf("%+v", docs)
	}
}
