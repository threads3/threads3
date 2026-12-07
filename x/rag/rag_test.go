package rag_test

import (
	"testing"

	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

func TestMemoryIndexerContract(t *testing.T) {
	retrievertest.Run(t, func(int) (xrag.Indexer, xrag.Retriever, error) {
		m := xrag.NewMemoryIndexer()
		return m, m, nil
	})
}
