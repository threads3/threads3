package durable_test

import (
	"testing"

	"github.com/threads3/threads3/durable/durabletest"
	"github.com/threads3/threads3/log"
)

func TestContractMemory(t *testing.T) {
	durabletest.Run(t, func(t *testing.T) log.Store { return log.NewMemory() })
}

func TestContractJSONL(t *testing.T) {
	durabletest.Run(t, func(t *testing.T) log.Store {
		return log.NewJSONL(t.TempDir())
	})
}
