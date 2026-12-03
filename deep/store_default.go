package deep

import (
	"errors"
	"sync"

	"github.com/threads3/threads3/kernel/checkpoint"
)

// DefaultStoreOpener opens a default file-backed checkpoint.Saver at path.
type DefaultStoreOpener func(path string) (saver checkpoint.Saver, closeFn func() error, err error)

var (
	defaultStoreMu sync.RWMutex
	defaultStoreFn DefaultStoreOpener
)

// RegisterDefaultStore registers the default file-backed thread store used
// when WithStateDir is set or when no explicit checkpointer/store is passed.
// For SQLite persistence, import github.com/threads3/threads3/kernel/checkpoint/sqlite
// and pass sqlite.Open via WithCheckpointer or RegisterDefaultStore.
// Passing nil clears the registration.
//
// Deprecated: the default file store was the checkpoint-era convenience;
// WithSessionStore(session.NewJSONL(dir)) persists to files with no
// registration at all. Migration guide: docs/migration.md.
func RegisterDefaultStore(open DefaultStoreOpener) {
	defaultStoreMu.Lock()
	defaultStoreFn = open
	defaultStoreMu.Unlock()
}

func defaultStoreOpener() DefaultStoreOpener {
	defaultStoreMu.RLock()
	fn := defaultStoreFn
	defaultStoreMu.RUnlock()
	return fn
}

func openDefaultStore(path string) (checkpoint.Saver, func() error, error) {
	fn := defaultStoreOpener()
	if fn == nil {
		return nil, nil, errors.New("no default file store registered — use deep.WithCheckpointer (e.g. kernel/checkpoint/sqlite.Open), deep.WithStore, deep.InMemory, or deep.RegisterDefaultStore")
	}
	return fn(path)
}
