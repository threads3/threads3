package kvstore_test

import (
	"testing"

	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/kv/kvstoretest"
)

func TestMemory(t *testing.T) {
	kvstoretest.Run(t, func(t *testing.T, index *kvstore.Index, opts ...kvstore.Option) kvstore.Store {
		return kvstore.NewMemory(index, opts...)
	})
}
