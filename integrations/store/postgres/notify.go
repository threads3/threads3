package postgres

import (
	"context"
	"strings"

	"github.com/threads3/framework/store"
)

var _ store.Notifier = (*Store)(nil)

// Listen LISTENs on RunChannel over a dedicated pooled connection and
// delivers each notification; the channel closes when ctx ends or the
// connection fails.
func (s *Store) Listen(ctx context.Context) (<-chan store.RunChange, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, `LISTEN `+RunChannel); err != nil {
		conn.Release()
		return nil, err
	}
	out := make(chan store.RunChange, 256)
	go func() {
		defer close(out)
		// the connection carries a LISTEN: never hand it back to the pool
		defer func() { _ = conn.Hijack().Close(context.Background()) }()
		for {
			n, err := conn.Conn().WaitForNotification(ctx)
			if err != nil {
				return
			}
			scope, run, ok := strings.Cut(n.Payload, "\n")
			if !ok {
				continue
			}
			select {
			case out <- store.RunChange{Scope: scope, RunID: run}:
			default: // the reader is behind: polling catches up
			}
		}
	}()
	return out, nil
}
