// Package storesaver keeps kernel threads in a store.Store (SQLite,
// PostgreSQL, MySQL) next to the runtime's domain tables, and commits
// kernel.OnCommit[store.Tx] hooks atomically with a task's outcome.
//
//	st, _ := postgres.Open(ctx, dsn)
//	r, _ := g.Compile(kernel.WithCheckpointer(storesaver.New(st, "tenant-a")))
package storesaver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Saver is a checkpoint.Saver over a store, partitioned by scope.
type Saver struct {
	st    store.Store
	scope string
}

var (
	_ checkpoint.Saver     = (*Saver)(nil)
	_ checkpoint.Committer = (*Saver)(nil)
)

// New returns a saver storing threads under scope.
func New(st store.Store, scope string) *Saver { return &Saver{st: st, scope: scope} }

// Hook is the OnCommit function type this saver runs.
type Hook = func(ctx context.Context, tx store.Tx) error

func (s *Saver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	body, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	return s.st.Transact(ctx, func(tx store.Tx) error {
		return tx.Kernel().PutCheckpoint(ctx, &store.KernelCheckpointRecord{Scope: s.scope, ThreadID: cp.ThreadID, ID: cp.ID, Body: body})
	})
}

func (s *Saver) Get(ctx context.Context, threadID, id string) (*checkpoint.Checkpoint, error) {
	var rec store.KernelCheckpointRecord
	err := s.st.Transact(ctx, func(tx store.Tx) (err error) {
		rec, err = tx.Kernel().GetCheckpoint(ctx, s.scope, threadID, id)
		return err
	})
	if schema.CodeOf(err) == schema.CodeNotFound {
		return nil, checkpoint.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var cp checkpoint.Checkpoint
	return &cp, json.Unmarshal(rec.Body, &cp)
}

func (s *Saver) List(ctx context.Context, threadID string, limit int) ([]checkpoint.Checkpoint, error) {
	var recs []store.KernelCheckpointRecord
	if err := s.st.Transact(ctx, func(tx store.Tx) (err error) {
		recs, err = tx.Kernel().ListCheckpoints(ctx, s.scope, threadID, limit)
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]checkpoint.Checkpoint, len(recs))
	for i, r := range recs {
		if err := json.Unmarshal(r.Body, &out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Saver) PutRecord(ctx context.Context, threadID, checkpointID string, r checkpoint.Record) error {
	return s.PutRecordWith(ctx, threadID, checkpointID, r, nil)
}

// PutRecordWith stores r and runs hooks (each a Hook) in one transaction.
func (s *Saver) PutRecordWith(ctx context.Context, threadID, checkpointID string, r checkpoint.Record, hooks []any) error {
	fns := make([]Hook, len(hooks))
	for i, h := range hooks {
		fn, ok := h.(Hook)
		if !ok {
			return fmt.Errorf("storesaver: OnCommit hook %T is not a func(context.Context, store.Tx) error", h)
		}
		fns[i] = fn
	}
	return s.st.Transact(ctx, func(tx store.Tx) error {
		if err := tx.Kernel().PutRecord(ctx, s.scope, threadID, checkpointID, store.KernelRecord{TaskID: r.TaskID, Kind: r.Kind, Data: r.Data}); err != nil {
			return err
		}
		for _, fn := range fns {
			if err := fn(ctx, tx); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Saver) Records(ctx context.Context, threadID, checkpointID string) ([]checkpoint.Record, error) {
	var recs []store.KernelRecord
	if err := s.st.Transact(ctx, func(tx store.Tx) (err error) {
		recs, err = tx.Kernel().Records(ctx, s.scope, threadID, checkpointID)
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]checkpoint.Record, len(recs))
	for i, r := range recs {
		out[i] = checkpoint.Record{TaskID: r.TaskID, Kind: r.Kind, Data: r.Data}
	}
	return out, nil
}

func (s *Saver) DeleteThread(ctx context.Context, threadID string) error {
	return s.st.Transact(ctx, func(tx store.Tx) error { return tx.Kernel().DeleteThread(ctx, s.scope, threadID) })
}
