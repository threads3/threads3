package kernel_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
)

var errInjectedCrash = errors.New("chaos: injected storage crash")

// faultSaver wraps a Memory saver and fails the N-th write operation
// (Put or PutRecord) with errInjectedCrash to simulate process/storage
// crashes at every persistence boundary.
type faultSaver struct {
	*checkpoint.Memory
	mu      sync.Mutex
	failAt  int // 1-based write ordinal to fail; 0 = disabled
	writes  int
	tripped bool
}

func (f *faultSaver) trip() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes++
	if f.failAt > 0 && f.writes == f.failAt {
		f.tripped = true
		return errInjectedCrash
	}
	return nil
}

func (f *faultSaver) Put(ctx context.Context, cp checkpoint.Checkpoint) error {
	if err := f.trip(); err != nil {
		return err
	}
	return f.Memory.Put(ctx, cp)
}

func (f *faultSaver) PutRecord(ctx context.Context, threadID, checkpointID string, rec checkpoint.Record) error {
	if err := f.trip(); err != nil {
		return err
	}
	return f.Memory.PutRecord(ctx, threadID, checkpointID, rec)
}

// TestChaosCrashAtEveryWriteBoundary runs a multi-step fan-out graph and
// injects a storage failure at every single Put/PutRecord ordinal 1..N,
// verifying that recovering with a fresh Runnable reaches the exact same
// final state and never re-runs tasks whose result record was persisted.
func TestChaosCrashAtEveryWriteBoundary(t *testing.T) {
	ctx := context.Background()
	item := kernel.NewChannel[string]("item")
	results := kernel.NewReducedChannel("results", kernel.Append[string])
	summary := kernel.NewChannel[string]("summary")

	build := func(saver checkpoint.Saver, ran map[string]*atomic.Int32) *kernel.Runnable {
		g := kernel.New(item, results, summary).
			AddNode("work", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
				v := item.Get(s)
				ran[v].Add(1)
				return kernel.Update(results.Set([]string{"done:" + v})), nil
			}).
			AddNode("finish", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
				rs := results.Get(s)
				ran["finish"].Add(1)
				return kernel.Update(summary.Set(fmt.Sprintf("%d:%v", len(rs), rs))), nil
			}).
			AddSendEdges(kernel.START, func(kernel.State) []kernel.Send {
				return []kernel.Send{
					{Node: "work", Update: []kernel.Write{item.Set("a")}},
					{Node: "work", Update: []kernel.Write{item.Set("b")}},
					{Node: "work", Update: []kernel.Write{item.Set("c")}},
				}
			}, "work").
			AddEdge("work", "finish")
		r, err := g.Compile(kernel.WithCheckpointer(saver), kernel.WithMaxConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	// Baseline run to measure total write operations and expected final state.
	baseSaver := &faultSaver{Memory: checkpoint.NewMemory()}
	baseCounts := map[string]*atomic.Int32{"a": {}, "b": {}, "c": {}, "finish": {}}
	baseRes, err := build(baseSaver, baseCounts).Invoke(ctx, kernel.Thread("base"), kernel.Values())
	if err != nil {
		t.Fatalf("baseline failed: %v", err)
	}
	wantSummary := summary.Get(baseRes.State)
	wantResults := results.Get(baseRes.State)
	totalWrites := baseSaver.writes
	if totalWrites < 5 {
		t.Fatalf("expected >=5 persistence writes, got %d", totalWrites)
	}

	// Inject a crash at every single write ordinal 1..totalWrites.
	for k := 1; k <= totalWrites; k++ {
		t.Run(fmt.Sprintf("crash_at_write_%d", k), func(t *testing.T) {
			sv := &faultSaver{Memory: checkpoint.NewMemory(), failAt: k}
			counts := map[string]*atomic.Int32{"a": {}, "b": {}, "c": {}, "finish": {}}
			_, err := build(sv, counts).Invoke(ctx, kernel.Thread("t"), kernel.Values())
			if !errors.Is(err, errInjectedCrash) {
				t.Fatalf("write %d: expected injected crash, got %v", k, err)
			}
			// Lift fault and recover on a brand-new Runnable.
			sv.failAt = 0
			var res *kernel.Result
			if k == 1 {
				// First Put (initial input checkpoint) failed before the thread existed.
				res, err = build(sv, counts).Invoke(ctx, kernel.Thread("t"), kernel.Values())
			} else {
				res, err = build(sv, counts).Invoke(ctx, kernel.Thread("t"), nil)
			}
			if err != nil {
				t.Fatalf("write %d recovery failed: %v", k, err)
			}
			if got := summary.Get(res.State); got != wantSummary {
				t.Fatalf("write %d summary=%q, want %q", k, got, wantSummary)
			}
			if got := results.Get(res.State); !slices.Equal(got, wantResults) {
				t.Fatalf("write %d results=%v, want %v", k, got, wantResults)
			}
			// Every task ran at most twice (only the single task whose PutRecord failed may re-run).
			reRuns := 0
			for name, c := range counts {
				n := int(c.Load())
				if n < 1 || n > 2 {
					t.Fatalf("write %d task %s ran %d times", k, name, n)
				}
				if n == 2 {
					reRuns++
				}
			}
			if reRuns > 1 {
				t.Fatalf("write %d: %d tasks re-ran (already persisted tasks should not re-run)", k, reRuns)
			}
		})
	}
}

// TestChaosEffectCrashRequiresReconciliation verifies that if storage fails
// after BeginEffect's "started" mark is stored (before the task's result
// record is persisted), recovery surfaces PendingInterrupt{Unknown: true}
// instead of silently executing the side effect a second time.
func TestChaosEffectCrashRequiresReconciliation(t *testing.T) {
	ctx := context.Background()
	out := kernel.NewChannel[string]("out")

	var effectRuns atomic.Int32
	build := func(sv checkpoint.Saver) *kernel.Runnable {
		g := kernel.New(out).
			AddNode("charge", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
				rec, err := kernel.BeginEffect(ctx, map[string]any{"op": "charge", "amount": 100})
				if err != nil {
					return nil, err
				}
				if rec.Applied {
					return kernel.Update(out.Set("reconciled:" + rec.Note)), nil
				}
				effectRuns.Add(1)
				return kernel.Update(out.Set("charged")), nil
			}).
			AddEdge(kernel.START, "charge")
		r, err := g.Compile(kernel.WithCheckpointer(sv))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	// Write 1 = input checkpoint, Write 2 = BeginEffect "started" record,
	// Write 3 = task result record (crash here: effect ran, result lost!).
	sv := &faultSaver{Memory: checkpoint.NewMemory(), failAt: 3}
	_, err := build(sv).Invoke(ctx, kernel.Thread("pay-1"), kernel.Values())
	if !errors.Is(err, errInjectedCrash) {
		t.Fatalf("expected injected crash at result write, got %v", err)
	}
	if effectRuns.Load() != 1 {
		t.Fatalf("effect ran %d times before crash, want 1", effectRuns.Load())
	}

	// Recovery must NOT re-run the side effect; it must pause as Unknown.
	sv.failAt = 0
	res, err := build(sv).Invoke(ctx, kernel.Thread("pay-1"), nil)
	if err != nil {
		t.Fatalf("recovery error: %v", err)
	}
	if len(res.Interrupts) != 1 || !res.Interrupts[0].Unknown {
		t.Fatalf("expected Unknown interrupt for reconciliation, got %+v", res.Interrupts)
	}
	if effectRuns.Load() != 1 {
		t.Fatalf("side effect re-ran during recovery! count=%d", effectRuns.Load())
	}

	// Reconcile as Applied: finishes without re-executing the side effect.
	res, err = build(sv).Invoke(ctx, kernel.Thread("pay-1"), kernel.Resume(kernel.Reconcile{Applied: true, Note: "confirmed in ledger"}))
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if effectRuns.Load() != 1 {
		t.Fatalf("side effect re-ran after Applied verdict! count=%d", effectRuns.Load())
	}
	if got := out.Get(res.State); got != "reconciled:confirmed in ledger" {
		t.Fatalf("out = %q", got)
	}
}
