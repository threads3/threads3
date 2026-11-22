//go:build !threads3_nosqlite

package deep

import (
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/sqlite"
)

// openDefaultStore opens the default thread store: SQLite at path. Build
// with -tags threads3_nosqlite to leave SQLite out of the binary (then
// every agent names its store: WithStore, WithCheckpointer or InMemory).
func openDefaultStore(path string) (checkpoint.Saver, func() error, error) {
	s, err := sqlite.Open(path)
	if err != nil {
		return nil, nil, err
	}
	return s, s.Close, nil
}
