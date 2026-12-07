package weaviate

import (
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

var classes atomic.Int64

func TestLiveContract(t *testing.T) {
	base := os.Getenv("THREADS3_WEAVIATE_URL")
	if base == "" {
		t.Skip("THREADS3_WEAVIATE_URL not set")
	}
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		name := fmt.Sprintf("Threads3Test%d%d", time.Now().UnixNano(), classes.Add(1))
		s := &Store{BaseURL: base, Class: name, Dim: dim}
		if err := s.Ensure(t.Context()); err != nil {
			return nil, nil, err
		}
		return s, s, nil
	})
}

func TestMetaPropNameIsStableAndValid(t *testing.T) {
	if got := metaPropName("Kind"); got != metaPropName("Kind") || len(got) != 25 || got[0] != 'm' {
		t.Fatal(got)
	}
}
