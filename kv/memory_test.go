package kv_test

import (
	"testing"

	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/kv/kvtest"
)

func TestMemory(t *testing.T) {
	kvtest.Run(t, func(t *testing.T, index *kv.Index, opts ...kv.Option) kv.Store {
		return kv.NewMemory(index, opts...)
	})
}
