//go:build threads3_nosqlite

package deep

import (
	"errors"

	"github.com/threads3/threads3/kernel/checkpoint"
)

// openDefaultStore: built without SQLite (threads3_nosqlite), an agent
// must name its thread store.
func openDefaultStore(string) (checkpoint.Saver, func() error, error) {
	return nil, nil, errors.New("built with threads3_nosqlite: no default SQLite store — use deep.WithStore, deep.WithCheckpointer or deep.InMemory")
}
