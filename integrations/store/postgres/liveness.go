package postgres

import (
	"context"
	"time"

	"github.com/threads3/framework/store"
)

var _ store.Liveness = (*Store)(nil)

// engine_epochs holds each engine incarnation's heartbeat (multi-instance,
// design 20). Created on first use, so the store schema version is unchanged.
func (s *Store) ensureLiveness(ctx context.Context) error {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	if s.liveDDL {
		return nil
	}
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS engine_epochs (
		epoch BIGINT PRIMARY KEY, alive_until TIMESTAMPTZ NOT NULL)`); err != nil {
		return err
	}
	s.liveDDL = true
	return nil
}

// Heartbeat records that epoch is alive until the given time.
func (s *Store) Heartbeat(ctx context.Context, epoch int64, until time.Time) error {
	if err := s.ensureLiveness(ctx); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO engine_epochs (epoch, alive_until) VALUES ($1, $2)
		ON CONFLICT (epoch) DO UPDATE SET alive_until = EXCLUDED.alive_until`, epoch, until.UTC())
	return err
}

func (s *Store) epochs(ctx context.Context, q string, now time.Time) ([]int64, error) {
	if err := s.ensureLiveness(ctx); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, q, now.UTC())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var e int64
		if err := rows.Scan(&e); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// DeadEpochs lists epochs whose heartbeat expired before now.
func (s *Store) DeadEpochs(ctx context.Context, now time.Time) ([]int64, error) {
	return s.epochs(ctx, `SELECT epoch FROM engine_epochs WHERE alive_until < $1 ORDER BY epoch`, now)
}

// LiveEpochs lists epochs whose heartbeat has not expired.
func (s *Store) LiveEpochs(ctx context.Context, now time.Time) ([]int64, error) {
	return s.epochs(ctx, `SELECT epoch FROM engine_epochs WHERE alive_until >= $1 ORDER BY epoch`, now)
}

// Forget drops an epoch's heartbeat.
func (s *Store) Forget(ctx context.Context, epoch int64) error {
	if err := s.ensureLiveness(ctx); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM engine_epochs WHERE epoch = $1`, epoch)
	return err
}
