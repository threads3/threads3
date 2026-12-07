package s3

import (
	"context"
	xrag "github.com/threads3/threads3/x/rag"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLoadUnsignedEndpoint(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/bkt/dir/obj.txt") {
			t.Errorf("path %s", r.URL.Path)
		}
		w.Write([]byte("hello"))
	}))
	defer srv.Close()
	docs, err := xrag.Seq(context.Background(), Loader{Endpoint: srv.URL, Unsigned: true}.Load(context.Background(), xrag.Source{URI: "s3://bkt/dir/obj.txt"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || docs[0].Content != "hello" {
		t.Fatalf("%+v", docs)
	}
}

func TestHostStyleBucket(t *testing.T) {
	for _, bucket := range []string{"bkt", "a-b"} {
		if !hostStyleBucket(bucket) {
			t.Fatal(bucket)
		}
	}
	for _, bucket := range []string{"Legacy_Bkt", "legacy_bkt", "a.b"} {
		if hostStyleBucket(bucket) {
			t.Fatal(bucket)
		}
	}
}
