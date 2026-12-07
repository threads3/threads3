package rag_test

import (
	"testing"

	"github.com/threads3/threads3/rag"
	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/loadertest"
)

func TestComponentLoaderContract(t *testing.T) {
	loadertest.Run(t, rag.ComponentLoader{}, xrag.BytesSource("doc.md", []byte("# Title\n\nhello retrieval")), "hello retrieval")
}
