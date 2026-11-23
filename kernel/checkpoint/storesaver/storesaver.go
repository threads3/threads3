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
	"sync"
	"time"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

// Saver is a checkpoint.Saver over a store, partitioned by scope. It is a
// checkpoint.Locker too: a thread's lock is a lease row in the store, so
// processes sharing the store (several servers on one PostgreSQL) never
// run a thread at the same time — the per-thread serialization LangGraph
// leaves to its deployment server.
type Saver struct {
	st    store.Store
	scope string
	ttl   time.Duration // 0: no leases (LockThread is a no-op)
	held  sync.Map      // thread → lease owner held by this saver
}

var (
	_ checkpoint.Saver     = (*Saver)(nil)
	_ checkpoint.Committer = (*Saver)(nil)
	_ checkpoint.Locker    = (*Saver)(nil)
)

// DefaultLeaseTTL is how long a thread lease lives without renewal; the
// holder renews it every third of that.
const DefaultLeaseTTL = 30 * time.Second

// Option configures a Saver.
type Option func(*Saver)

// WithLeaseTTL sets the thread-lease lifetime (default DefaultLeaseTTL): a
// crashed holder's thread frees up after it.
func WithLeaseTTL(d time.Duration) Option { return func(s *Saver) { s.ttl = d } }

// WithoutLeases turns thread locking off, for hosts that serialize threads
// themselves (the runtime engine's run claims).
func WithoutLeases() Option { return func(s *Saver) { s.ttl = 0 } }

// New returns a saver storing threads under scope.
func New(st store.Store, scope string, opts ...Option) *Saver {
	s := &Saver{st: st, scope: scope, ttl: DefaultLeaseTTL}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Hook is the OnCommit function type this saver runs.
type Hook = func(ctx context.Context, tx store.Tx) error

// LockThread takes the thread's lease (see checkpoint.Locker), renewing it
// until unlock; waiting polls with backoff up to a second.
func (s *Saver) LockThread(ctx context.Context, threadID string, wait bool) (context.Context, func(), error) {
	if s.ttl <= 0 {
		return ctx, func() {}, nil
	}
	owner := id.New("lease")
	for delay := 20 * time.Millisecond; ; delay = min(2*delay, time.Second) {
		ok, err := s.lease(ctx, threadID, owner)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			break
		}
		if !wait {
			return nil, nil, checkpoint.ErrThreadBusy
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	s.held.Store(threadID, owner)
	lctx, cancel := context.WithCancelCause(ctx)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(s.ttl / 3)
		defer t.Stop()
		renewed := time.Now()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				ok, err := s.lease(context.WithoutCancel(lctx), threadID, owner)
				switch {
				case err == nil && ok:
					renewed = time.Now()
				case err == nil || time.Since(renewed) >= s.ttl:
					// taken over, or unrenewable for a whole ttl
					cancel(checkpoint.ErrLeaseLost)
					return
				}
			}
		}
	}()
	var once sync.Once
	return lctx, func() {
		once.Do(func() {
			close(stop)
			<-done
			s.held.CompareAndDelete(threadID, owner)
			bg := context.WithoutCancel(ctx)
			_ = s.st.Transact(bg, func(tx store.Tx) error { return tx.Kernel().ReleaseLease(bg, s.scope, threadID, owner) })
			cancel(nil)
		})
	}, nil
}

func (s *Saver) lease(ctx context.Context, threadID, owner string) (ok bool, err error) {
	err = s.st.Transact(ctx, func(tx store.Tx) error {
		// Pass zero time so network databases (PostgreSQL, MySQL) use their
		// own server clock rather than the caller's wall clock.
		ok, err = tx.Kernel().Lease(ctx, s.scope, threadID, owner, time.Time{}, s.ttl)
		return err
	})
	return ok, err
}

// fence refuses a write to a thread whose lease this saver held and lost
// (in the write's own transaction, so a stale holder never commits).
func (s *Saver) fence(ctx context.Context, tx store.Tx, threadID string) error {
	owner, ok := s.held.Load(threadID)
	if !ok {
		return nil
	}
	holds, err := tx.Kernel().HoldsLease(ctx, s.scope, threadID, owner.(string))
	if err == nil && !holds {
		err = checkpoint.ErrLeaseLost
	}
	return err
}

func (s *Saver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	body, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	return s.st.Transact(ctx, func(tx store.Tx) error {
		if err := s.fence(ctx, tx, cp.ThreadID); err != nil {
			return err
		}
		return tx.Kernel().PutCheckpoint(ctx, &store.KernelCheckpointRecord{Scope: s.scope, ThreadID: cp.ThreadID, ID: cp.ID, Body: body})
	})
}

// read runs a read-only fn in a read transaction when the store has one
// (SQLite: no write lock, so reads do not queue behind writers).
func (s *Saver) read(ctx context.Context, fn func(store.Tx) error) error {
	if r, ok := s.st.(interface {
		Read(ctx context.Context, fn func(store.Tx) error) error
	}); ok {
		return r.Read(ctx, fn)
	}
	return s.st.Transact(ctx, fn)
}

func (s *Saver) Get(ctx context.Context, threadID, id string) (*checkpoint.Checkpoint, error) {
	var rec store.KernelCheckpointRecord
	err := s.read(ctx, func(tx store.Tx) (err error) {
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
	if err := s.read(ctx, func(tx store.Tx) (err error) {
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
	return s.PutSteps(ctx, []checkpoint.StepWrite{{ThreadID: threadID, CheckpointID: checkpointID, Record: &r, Hooks: hooks}})
}

// PutSteps implements checkpoint.StepCommitter: one transaction, steps in
// order, each thread fenced once.
func (s *Saver) PutSteps(ctx context.Context, steps []checkpoint.StepWrite) error {
	type prepared struct {
		fns  []Hook
		body []byte
	}
	prep := make([]prepared, len(steps))
	for i, st := range steps {
		for _, h := range st.Hooks {
			fn, ok := h.(Hook)
			if !ok {
				return fmt.Errorf("storesaver: OnCommit hook %T is not a func(context.Context, store.Tx) error", h)
			}
			prep[i].fns = append(prep[i].fns, fn)
		}
		if st.Next != nil {
			b, err := json.Marshal(st.Next)
			if err != nil {
				return err
			}
			prep[i].body = b
		}
	}
	return s.st.Transact(ctx, func(tx store.Tx) error {
		fenced := map[string]bool{}
		for i, st := range steps {
			for _, th := range []string{st.ThreadID, nextThread(st)} {
				if th != "" && !fenced[th] {
					if err := s.fence(ctx, tx, th); err != nil {
						return err
					}
					fenced[th] = true
				}
			}
			if r := st.Record; r != nil {
				if err := tx.Kernel().PutRecord(ctx, s.scope, st.ThreadID, st.CheckpointID, store.KernelRecord{TaskID: r.TaskID, Kind: r.Kind, Data: r.Data}); err != nil {
					return err
				}
			}
			for _, fn := range prep[i].fns {
				if err := fn(ctx, tx); err != nil {
					return err
				}
			}
			if st.Next != nil {
				if err := tx.Kernel().PutCheckpoint(ctx, &store.KernelCheckpointRecord{Scope: s.scope, ThreadID: st.Next.ThreadID, ID: st.Next.ID, Body: prep[i].body}); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func nextThread(st checkpoint.StepWrite) string {
	if st.Next == nil {
		return ""
	}
	return st.Next.ThreadID
}

func (s *Saver) Records(ctx context.Context, threadID, checkpointID string) ([]checkpoint.Record, error) {
	var recs []store.KernelRecord
	if err := s.read(ctx, func(tx store.Tx) (err error) {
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

// ThreadRecords implements checkpoint.ThreadRecorder: one query when the
// store's KernelTx has store.KernelThreadRecords.
func (s *Saver) ThreadRecords(ctx context.Context, threadID string) (map[string][]checkpoint.Record, error) {
	out := map[string][]checkpoint.Record{}
	err := s.read(ctx, func(tx store.Tx) error {
		k := tx.Kernel()
		all := map[string][]store.KernelRecord{}
		if tr, ok := k.(store.KernelThreadRecords); ok {
			var err error
			if all, err = tr.ThreadRecords(ctx, s.scope, threadID); err != nil {
				return err
			}
		} else {
			cps, err := k.ListCheckpoints(ctx, s.scope, threadID, 0)
			if err != nil {
				return err
			}
			for _, cp := range cps {
				if all[cp.ID], err = k.Records(ctx, s.scope, threadID, cp.ID); err != nil {
					return err
				}
			}
		}
		for id, recs := range all {
			for _, r := range recs {
				out[id] = append(out[id], checkpoint.Record{TaskID: r.TaskID, Kind: r.Kind, Data: r.Data})
			}
		}
		return nil
	})
	return out, err
}

// DeleteCheckpoints implements checkpoint.Pruner.
func (s *Saver) DeleteCheckpoints(ctx context.Context, threadID string, ids []string) error {
	return s.st.Transact(ctx, func(tx store.Tx) error {
		if err := s.fence(ctx, tx, threadID); err != nil {
			return err
		}
		return tx.Kernel().DeleteCheckpoints(ctx, s.scope, threadID, ids)
	})
}

func (s *Saver) DeleteThread(ctx context.Context, threadID string) error {
	return s.st.Transact(ctx, func(tx store.Tx) error {
		if err := s.fence(ctx, tx, threadID); err != nil {
			return err
		}
		return tx.Kernel().DeleteThread(ctx, s.scope, threadID)
	})
}
