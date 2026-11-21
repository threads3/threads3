package rag_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/rag"
)

func ExampleIndex() {
	ctx := context.Background()
	ix := &rag.Index{Store: kvstore.NewMemory(nil)}
	_, _ = ix.Add(ctx,
		rag.Document{ID: "go-concurrency", Title: "Go Concurrency", Text: "Goroutines communicate over channels with select."},
		rag.Document{ID: "go-errors", Title: "Go Errors", Text: "Wrap errors with %w and inspect them with errors.Is."},
	)
	hits, _ := ix.Search(ctx, "channels", 1, nil)
	fmt.Println(hits[0].Title)
	// Output:
	// Go Concurrency
}
