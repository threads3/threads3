package chroma

import (
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

var collections atomic.Int64

func TestLiveContract(t *testing.T) {
	base := os.Getenv("THREADS3_CHROMA_URL")
	if base == "" {
		t.Skip("THREADS3_CHROMA_URL not set")
	}
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		name := fmt.Sprintf("threads3-test-%d-%d", time.Now().UnixNano(), collections.Add(1))
		s := &Store{BaseURL: base, Collection: name, Dim: dim}
		if err := s.Ensure(t.Context()); err != nil {
			return nil, nil, err
		}
		return s, s, nil
	})
}
