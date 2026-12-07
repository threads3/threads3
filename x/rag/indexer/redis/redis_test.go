package redis

import (
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	redisv9 "github.com/redis/go-redis/v9"
	xrag "github.com/threads3/threads3/x/rag"
	"github.com/threads3/threads3/x/rag/retrievertest"
)

var testKeys atomic.Int64

func TestLiveContract(t *testing.T) {
	addr := os.Getenv("THREADS3_REDIS_ADDR")
	if addr == "" {
		t.Skip("THREADS3_REDIS_ADDR not set")
	}
	c := redisv9.NewClient(&redisv9.Options{Addr: addr})
	defer c.Close()
	retrievertest.Run(t, func(dim int) (xrag.Indexer, xrag.Retriever, error) {
		key := fmt.Sprintf("threads3-test-%d-%d", time.Now().UnixNano(), testKeys.Add(1))
		s := &Store{Client: c, Key: key, Dim: dim}
		if err := s.Ensure(t.Context()); err != nil {
			return nil, nil, err
		}
		t.Cleanup(func() { _ = c.Del(t.Context(), key).Err() })
		return s, s, nil
	})
}
