// Package durabletest is the contract suite for durable execution stores.
// It injects a crash at every workflow append and checks deterministic
// replay, including the exactly-once reconciliation path of non-idempotent
// effects.
package durabletest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
)

var errInjected = errors.New("durabletest: injected crash")

// Run checks durable execution on stores created by fresh. fresh must
// return an independent empty store (or independent namespace) each time.
func Run(t *testing.T, fresh func(t *testing.T) log.Store) {
	t.Helper()
	t.Run("CrashAtEveryAppend", func(t *testing.T) { crashAtEveryAppend(t, fresh) })
	t.Run("DeterministicPrograms", func(t *testing.T) { deterministicPrograms(t, fresh) })
}

type injectStore struct {
	base log.Store
	left int
	mu   sync.Mutex
}

func (s *injectStore) Create(ctx context.Context, h log.Header) (log.Handle, error) {
	wh, err := s.base.Create(ctx, h)
	if err != nil {
		return nil, err
	}
	return &injectHandle{Handle: wh, store: s}, nil
}

func (s *injectStore) Open(ctx context.Context, id string, access log.Access) (log.Handle, error) {
	wh, err := s.base.Open(ctx, id, access)
	if err != nil {
		return nil, err
	}
	return &injectHandle{Handle: wh, store: s}, nil
}

func (s *injectStore) Stat(ctx context.Context, id string) (log.Info, error) {
	return s.base.Stat(ctx, id)
}
func (s *injectStore) List(ctx context.Context) ([]log.Info, error) { return s.base.List(ctx) }
func (s *injectStore) Delete(ctx context.Context, id string) error  { return s.base.Delete(ctx, id) }

type injectHandle struct {
	log.Handle
	store *injectStore
	once  sync.Once
}

func (h *injectHandle) Append(ctx context.Context, es ...log.Entry) ([]log.Entry, error) {
	h.store.mu.Lock()
	if h.store.left == 0 {
		h.store.mu.Unlock()
		h.once.Do(func() { h.Handle.Close() })
		return nil, errInjected
	}
	h.store.left--
	h.store.mu.Unlock()
	return h.Handle.Append(ctx, es...)
}

func (h *injectHandle) Close() error {
	var err error
	h.once.Do(func() { err = h.Handle.Close() })
	return err
}

func crashAtEveryAppend(t *testing.T, fresh func(t *testing.T) log.Store) {
	t.Helper()
	// The workflow appends: step one, step two, effect(started),
	// effect(finished). Snapshots are disabled so the positions are exact.
	for crashAt := 0; crashAt < 4; crashAt++ {
		t.Run(fmt.Sprint("append", crashAt), func(t *testing.T) {
			base := fresh(t)
			var effects atomic.Int32
			fn := func(c durable.Ctx) (int, error) {
				a, err := durable.Step(c, "one", func(context.Context) (int, error) { return 2, nil })
				if err != nil {
					return 0, err
				}
				b, err := durable.Step(c, "two", func(context.Context) (int, error) { return 3, nil })
				if err != nil {
					return 0, err
				}
				e, err := durable.Effect(c, "effect", nil, func(context.Context) (int, error) {
					effects.Add(1)
					return 5, nil
				})
				if err != nil {
					return 0, err
				}
				return a + b + e, nil
			}
			ctx := context.Background()
			injected := &injectStore{base: base, left: crashAt}
			_, err := durable.Run(ctx, injected, "t", fn, durable.WithSnapshotEvery(0))
			if !errors.Is(err, errInjected) {
				t.Fatalf("first run error = %v, want injected crash", err)
			}
			res, err := durable.Run(ctx, base, "t", fn, durable.WithSnapshotEvery(0))
			if err != nil {
				t.Fatalf("recovery: %v", err)
			}
			if res.Status == durable.StatusOutcomeUnknown {
				if len(res.Pending) != 1 {
					t.Fatalf("unknown pending: %+v", res.Pending)
				}
				if err := durable.Reconcile(ctx, base, "t", res.Pending[0].Key, durable.Verdict{Applied: true, Result: 5, Note: "observed once"}); err != nil {
					t.Fatalf("reconcile: %v", err)
				}
				res, err = durable.Run(ctx, base, "t", fn, durable.WithSnapshotEvery(0))
				if err != nil {
					t.Fatalf("reconciled recovery: %v", err)
				}
			}
			if res.Status != durable.StatusDone || res.Out != 10 {
				t.Fatalf("recovered result: %+v", res)
			}
			if got := effects.Load(); got != 1 {
				t.Fatalf("effect ran %d times, want exactly once", got)
			}
		})
	}
}

func deterministicPrograms(t *testing.T, fresh func(t *testing.T) log.Store) {
	t.Helper()
	for seed := int64(0); seed < 8; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			st := fresh(t)
			rng := rand.New(rand.NewSource(seed))
			program := make([]int, 8+rng.Intn(8))
			for i := range program {
				program[i] = rng.Intn(5)
			}
			fn := func(c durable.Ctx) ([]uint64, error) {
				out := make([]uint64, 0, len(program)+2)
				var parallel []durable.Future[uint64]
				for i, op := range program {
					i, op := i, op
					work := func(c durable.Ctx) (uint64, error) {
						switch op {
						case 0:
							now, err := durable.Now(c)
							return uint64(now.UnixNano()), err
						case 1:
							return durable.Rand(c)
						default:
							return durable.Step(c, "value", func(context.Context) (uint64, error) {
								return uint64(op*100 + i), nil
							})
						}
					}
					if i%4 == 3 {
						parallel = append(parallel, durable.Go(c, "parallel", work))
						continue
					}
					v, err := work(c)
					if err != nil {
						return nil, err
					}
					out = append(out, v)
				}
				for _, f := range parallel {
					v, err := f.Wait()
					if err != nil {
						return nil, err
					}
					out = append(out, v)
				}
				return out, nil
			}
			ctx := context.Background()
			var first durable.Result[[]uint64]
			for range len(program) + 1 {
				var err error
				first, err = durable.Run(ctx, st, "t", fn)
				if err != nil {
					t.Fatalf("run: %+v %v", first, err)
				}
				if first.Status == durable.StatusDone {
					break
				}
				if first.Status != durable.StatusPaused || len(first.Pending) == 0 {
					t.Fatalf("unexpected pause: %+v", first)
				}
				answers := map[string]any{}
				for _, p := range first.Pending {
					answers[p.Key] = uint64(len(p.Key)) + uint64(seed)
				}
				if err := durable.Resume(ctx, st, "t", answers); err != nil {
					t.Fatalf("resume: %v", err)
				}
			}
			if first.Status != durable.StatusDone {
				t.Fatalf("did not finish: %+v", first)
			}
			second, err := durable.Run(ctx, st, "t", fn)
			if err != nil || second.Status != durable.StatusDone {
				t.Fatalf("replay: %+v %v", second, err)
			}
			a, _ := json.Marshal(first.Out)
			b, _ := json.Marshal(second.Out)
			if string(a) != string(b) {
				t.Fatalf("nondeterministic replay:\nfirst  %s\nsecond %s", a, b)
			}
		})
	}
}
