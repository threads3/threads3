package elasticsearch

import (
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

var indexes atomic.Int64

func TestLiveElasticsearchContract(t *testing.T) {
	base := os.Getenv("THREADS3_ELASTICSEARCH_URL")
	if base == "" {
		t.Skip("THREADS3_ELASTICSEARCH_URL not set")
	}
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		name := fmt.Sprintf("threads3-test-%d-%d", time.Now().UnixNano(), indexes.Add(1))
		s := &Store{BaseURL: base, Index: name, Dim: dim}
		if err := s.Ensure(t.Context()); err != nil {
			return nil, nil, err
		}
		return s, s, nil
	})
}

func TestLiveOpenSearchContract(t *testing.T) {
	base := os.Getenv("THREADS3_OPENSEARCH_URL")
	if base == "" {
		t.Skip("THREADS3_OPENSEARCH_URL not set")
	}
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		name := fmt.Sprintf("threads3-os-test-%d-%d", time.Now().UnixNano(), indexes.Add(1))
		s := &Store{BaseURL: base, Index: name, Dim: dim, Flavor: OpenSearch}
		if err := s.Ensure(t.Context()); err != nil {
			return nil, nil, err
		}
		return s, s, nil
	})
}
