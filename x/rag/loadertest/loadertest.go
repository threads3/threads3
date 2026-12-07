// Package loadertest is the contract suite for rag Loader implementations.
package loadertest

import (
	"context"
	"errors"
	"io"
	"iter"
	"strings"
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
)

type closeTracker struct {
	io.Reader
	close func() error
}

func (r *closeTracker) Close() error { return r.close() }

// Run checks streaming, document ids, error propagation and reader closure.
// source must describe input the loader accepts and expect at least one
// document whose content contains want.
func Run(t *testing.T, loader xrag.Loader, source xrag.Source, want string) {
	t.Helper()
	ctx := context.Background()
	closed := false
	if source.Open != nil {
		open := source.Open
		source.Open = func(ctx context.Context) (io.ReadCloser, error) {
			r, err := open(ctx)
			if err != nil {
				return nil, err
			}
			return &closeTracker{Reader: r, close: func() error { closed = true; return r.Close() }}, nil
		}
	}
	var docs []xrag.Document
	for d, err := range loader.Load(ctx, source) {
		if err != nil {
			t.Fatalf("load: %v", err)
		}
		if d.ID == "" {
			t.Fatalf("document without id: %+v", d)
		}
		docs = append(docs, d)
	}
	if len(docs) == 0 {
		t.Fatal("loader returned no documents")
	}
	found := false
	for _, d := range docs {
		if strings.Contains(d.Content, want) {
			found = true
		}
	}
	if !found {
		t.Fatalf("content %q not found in %+v", want, docs)
	}
	if source.Open != nil && !closed {
		t.Fatal("loader did not close source reader")
	}
}

// RunError checks that a loader propagates iterator errors rather than
// converting them into documents.
func RunError(t *testing.T, seq iter.Seq2[xrag.Document, error], want error) {
	t.Helper()
	for _, err := range seq {
		if errors.Is(err, want) {
			return
		}
		if err == nil {
			t.Fatal("loader emitted a document for an errored source")
		}
		t.Fatalf("error %v does not wrap %v", err, want)
	}
	t.Fatalf("loader ended without propagating %v", want)
}
