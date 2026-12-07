package webpage

import (
	"context"
	"io"
	"strings"
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
)

func open(text string) func(context.Context) (io.ReadCloser, error) {
	return func(context.Context) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(text)), nil }
}

func TestLoaderExtractsReadableText(t *testing.T) {
	docs, err := xrag.Seq(context.Background(), Loader{}.Load(context.Background(), xrag.Source{URI: "https://x", Open: open(`<html><head><title>T</title><script>bad</script></head><body><nav>n</nav><article><h1>Hello</h1><p>world</p></article></body></html>`)}))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 || !strings.Contains(docs[0].Content, "Hello world") || strings.Contains(docs[0].Content, "bad") || docs[0].Metadata["title"] != "T" {
		t.Fatalf("%+v", docs)
	}
}
