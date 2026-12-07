package rag_test

import (
	"context"
	"strings"
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
)

type tinyEmbed struct{}

func (tinyEmbed) Dim() int { return 2 }
func (tinyEmbed) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, s := range texts {
		if strings.Contains(s, "car") {
			out[i] = []float32{0, 1}
		} else {
			out[i] = []float32{1, 0}
		}
	}
	return out, nil
}

func collect(t *testing.T, seq func(func(xrag.Document, error) bool)) []xrag.Document {
	t.Helper()
	var out []xrag.Document
	for d, err := range seq {
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, d)
	}
	return out
}

func one(d xrag.Document) func(func(xrag.Document, error) bool) {
	return func(y func(xrag.Document, error) bool) { y(d, nil) }
}

func TestMarkdownTransformer(t *testing.T) {
	docs := collect(t, xrag.MarkdownTransformer{}.Transform(context.Background(), one(xrag.Document{ID: "d", Content: "intro\n\n# A\nalpha\n\n## B\nbeta"})))
	if len(docs) != 3 || docs[1].Metadata["heading"] != "A" || docs[2].Metadata["heading_level"] != 2 {
		t.Fatalf("%+v", docs)
	}
}

func TestSemanticTransformer(t *testing.T) {
	docs := collect(t, xrag.SemanticTransformer{Embedder: tinyEmbed{}, Threshold: .5}.Transform(context.Background(), one(xrag.Document{ID: "d", Content: "apple fruit\n\npear fruit\n\ncar vehicle"})))
	if len(docs) != 2 || !strings.Contains(docs[1].Content, "car") {
		t.Fatalf("%+v", docs)
	}
}

func TestMinHashDedup(t *testing.T) {
	seq := func(y func(xrag.Document, error) bool) {
		y(xrag.Document{ID: "a", Content: "red apple pie"}, nil)
		y(xrag.Document{ID: "b", Content: "red apple pie"}, nil)
		y(xrag.Document{ID: "c", Content: "blue car"}, nil)
	}
	docs := collect(t, xrag.MinHashDedup{}.Transform(context.Background(), seq))
	if len(docs) != 2 {
		t.Fatalf("%+v", docs)
	}
}

func TestCodeTransformer(t *testing.T) {
	docs := collect(t, xrag.CodeTransformer{Size: 20}.Transform(context.Background(), one(xrag.Document{ID: "d", Content: "func a() {\n}\n\nfunc b() {\n}"})))
	if len(docs) < 2 {
		t.Fatalf("%+v", docs)
	}
}
