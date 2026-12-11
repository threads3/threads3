package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

func TestStepReplaysRecordedResult(t *testing.T) {
	st := log.NewMemory()
	var calls atomic.Int32
	fn := func(c durable.Ctx) (string, error) {
		return durable.Step(c, "answer", func(context.Context) (string, error) {
			calls.Add(1)
			return "42", nil
		})
	}
	res, err := durable.Run(context.Background(), st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != "42" {
		t.Fatalf("first run: %+v %v", res, err)
	}
	res, err = durable.Run(context.Background(), st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != "42" {
		t.Fatalf("replay: %+v %v", res, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("step calls = %d, want 1", got)
	}
}

func TestStepAndEffectPrepareOnlyForFreshExecution(t *testing.T) {
	st := log.NewMemory()
	var stepPrep, effectPrep atomic.Int32
	fn := func(c durable.Ctx) (string, error) {
		if _, err := durable.Step(c, "step", func(context.Context) (string, error) { return "s", nil },
			durable.StepPrepare(func(context.Context) error { stepPrep.Add(1); return nil })); err != nil {
			return "", err
		}
		if _, err := durable.Effect(c, "effect", nil, func(context.Context) (string, error) { return "e", nil },
			durable.EffectPrepare(func(context.Context) error { effectPrep.Add(1); return nil })); err != nil {
			return "", err
		}
		return "done", nil
	}
	for i := 0; i < 2; i++ {
		res, err := durable.Run(context.Background(), st, "prepare-replay", fn)
		if err != nil || res.Status != durable.StatusDone {
			t.Fatalf("run %d: %+v %v", i, res, err)
		}
	}
	if stepPrep.Load() != 1 || effectPrep.Load() != 1 {
		t.Fatalf("prepare counts step=%d effect=%d", stepPrep.Load(), effectPrep.Load())
	}
}

func TestPrepareCancellationPreventsFreshExecution(t *testing.T) {
	st := log.NewMemory()
	ctx, cancel := context.WithCancel(context.Background())
	var stepRan, effectRan atomic.Int32
	fn := func(c durable.Ctx) (string, error) {
		if _, err := durable.Step(c, "step", func(context.Context) (string, error) {
			stepRan.Add(1)
			return "s", nil
		}, durable.StepPrepare(func(context.Context) error { cancel(); return nil })); err != nil {
			return "", err
		}
		if _, err := durable.Effect(c, "effect", nil, func(context.Context) (string, error) {
			effectRan.Add(1)
			return "e", nil
		}, durable.EffectPrepare(func(context.Context) error { return nil })); err != nil {
			return "", err
		}
		return "done", nil
	}
	_, err := durable.Run(ctx, st, "prepare-cancel", fn)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
	if stepRan.Load() != 0 || effectRan.Load() != 0 {
		t.Fatalf("bodies ran step=%d effect=%d", stepRan.Load(), effectRan.Load())
	}
}

func TestAwaitResume(t *testing.T) {
	st := log.NewMemory()
	var steps atomic.Int32
	fn := func(c durable.Ctx) (string, error) {
		if _, err := durable.Step(c, "before", func(context.Context) (bool, error) {
			steps.Add(1)
			return true, nil
		}); err != nil {
			return "", err
		}
		answer, err := durable.Await[string](c, "approve", map[string]string{"question": "continue?"})
		if err != nil {
			return "", err
		}
		return answer, nil
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first run: %+v %v", res, err)
	}
	if len(res.Pending) != 1 || res.Pending[0].Key != "approve" {
		t.Fatalf("pending: %+v", res.Pending)
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"approve": "yes"}); err != nil {
		t.Fatal(err)
	}
	countResumes := func() int {
		h, err := st.Open(ctx, "t", log.ReadOnly)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		entries, err := log.All(ctx, h)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, entry := range entries {
			if log.Resume.Is(entry) {
				count++
			}
		}
		return count
	}
	beforeRetry := countResumes()
	// A queue worker that crashes after the durable write but before acknowledging
	// its task retries the same answer byte-for-byte. That retry must be a safe
	// no-op, not a conflict with the answer it already wrote.
	if err := durable.Resume(ctx, st, "t", map[string]any{"approve": "yes"}); err != nil {
		t.Fatalf("exact duplicate resume: %v", err)
	}
	if got := countResumes(); got != beforeRetry {
		t.Fatalf("exact duplicate appended resume entries: before=%d after=%d", beforeRetry, got)
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"approve": "no"}); err == nil {
		t.Fatal("conflicting duplicate resume succeeded")
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"unknown": true}); err == nil {
		t.Fatal("unknown await resume succeeded")
	}
	res, err = durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != "yes" {
		t.Fatalf("resumed: %+v %v", res, err)
	}
	if got := steps.Load(); got != 1 {
		t.Fatalf("before calls = %d, want 1", got)
	}
}

func TestExactDuplicateResumeMatchesLargeIntegerSpellings(t *testing.T) {
	st := log.NewMemory()
	thread := "large-number-spellings"
	fn := func(c durable.Ctx) (any, error) {
		return durable.Await[any](c, "approve", nil)
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, thread, fn)
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first run: %+v %v", res, err)
	}
	largeInteger := "1" + strings.Repeat("0", 32)
	initial := map[string]any{
		"approve": json.RawMessage(`{"type":"edit","args":{"n":` + largeInteger + `}}`),
	}
	if err := durable.Resume(ctx, st, thread, initial); err != nil {
		t.Fatalf("initial resume: %v", err)
	}
	h, err := st.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	before := h.Len()
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	retry := map[string]any{
		"approve": map[string]any{"type": "edit", "args": map[string]any{"n": json.Number("1e32")}},
	}
	if err := durable.Resume(ctx, st, thread, retry); err != nil {
		t.Fatalf("same large integer in exponent spelling was rejected: %v", err)
	}
	h, err = st.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if got := h.Len(); got != before {
		t.Fatalf("exact retry appended entries; len=%d want %d", got, before)
	}
}

func TestExactDuplicateResumeIgnoresJSONObjectOrder(t *testing.T) {
	st := log.NewMemory()
	fn := func(c durable.Ctx) (any, error) {
		return durable.Await[any](c, "approve", nil)
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, "t-json-order", fn)
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first run: %+v %v", res, err)
	}
	// A synchronous/direct answer can preserve producer field order. A queued
	// copy of the same JSON object may order fields differently after decoding;
	// object order is not meaningful JSON identity and must not become a
	// conflicting answer during recovery.
	if err := durable.Resume(ctx, st, "t-json-order", map[string]any{"approve": json.RawMessage(`{"type":"edit","args":{"n":1}}`)}); err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, st, "t-json-order", map[string]any{"approve": map[string]any{"args": map[string]any{"n": 1}, "type": "edit"}}); err != nil {
		t.Fatalf("same JSON object with reordered fields rejected: %v", err)
	}
	if err := durable.Resume(ctx, st, "t-json-order", map[string]any{"approve": map[string]any{"args": map[string]any{"n": 2}, "type": "edit"}}); err == nil {
		t.Fatal("conflicting nested JSON value accepted")
	}
}

func TestGoFuturesReplay(t *testing.T) {
	st := log.NewMemory()
	var calls atomic.Int32
	fn := func(c durable.Ctx) (int, error) {
		fs := make([]durable.Future[int], 4)
		for i := range fs {
			n := i
			fs[i] = durable.Go(c, fmt.Sprint("worker", n), func(c durable.Ctx) (int, error) {
				return durable.Step(c, "work", func(context.Context) (int, error) {
					calls.Add(1)
					return n + 1, nil
				})
			})
		}
		total := 0
		for _, f := range fs {
			v, err := f.Wait()
			if err != nil {
				return 0, err
			}
			total += v
		}
		return total, nil
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != 10 {
		t.Fatalf("first: %+v %v", res, err)
	}
	res, err = durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != 10 {
		t.Fatalf("replay: %+v %v", res, err)
	}
	if got := calls.Load(); got != 4 {
		t.Fatalf("calls = %d, want 4", got)
	}
}

func TestRecordedErrorReplaysAsDurableError(t *testing.T) {
	st := log.NewMemory()
	boom := errors.New("boom")
	var calls atomic.Int32
	var sawDurableError atomic.Bool
	fn := func(c durable.Ctx) (bool, error) {
		_, err := durable.Step(c, "fail", func(context.Context) (bool, error) {
			calls.Add(1)
			return false, boom
		})
		if err == nil {
			return false, errors.New("no step error")
		}
		var de *durable.Error
		if errors.As(err, &de) {
			sawDurableError.Store(true)
		}
		return true, nil
	}
	ctx := context.Background()
	if res, err := durable.Run(ctx, st, "t", fn); err != nil || res.Status != durable.StatusDone || !res.Out {
		t.Fatalf("first: %+v %v", res, err)
	}
	res, err := durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || !res.Out {
		t.Fatalf("replay: %+v %v", res, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("calls = %d, want 1", got)
	}
	if !sawDurableError.Load() {
		t.Fatal("replayed error is not *durable.Error")
	}
}

func TestEffectUnknownOutcomeReconciles(t *testing.T) {
	st := log.NewMemory()
	var calls atomic.Int32
	fn := func(c durable.Ctx) (string, error) {
		return durable.Effect(c, "charge", map[string]any{"amount": 10}, func(ctx context.Context) (string, error) {
			calls.Add(1)
			return "receipt", nil
		})
	}
	res, err := durable.Run(context.Background(), st, "effect-ok", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != "receipt" || calls.Load() != 1 {
		t.Fatalf("completed effect: %+v calls=%d err=%v", res, calls.Load(), err)
	}

	var cancel context.CancelFunc
	crashed := func(c durable.Ctx) (string, error) {
		return durable.Effect(c, "charge", nil, func(ctx context.Context) (string, error) {
			calls.Add(1)
			cancel()
			return "", context.Canceled
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err = durable.Run(ctx, st, "effect-crash", crashed)
	if err == nil {
		t.Fatal("cancelled run: no error")
	}
	calls.Store(0)
	res, err = durable.Run(context.Background(), st, "effect-crash", crashed)
	if err != nil || res.Status != durable.StatusOutcomeUnknown {
		t.Fatalf("recovered: %+v %v", res, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("unknown effect re-ran %d times", calls.Load())
	}
	if len(res.Pending) != 1 || !res.Pending[0].Unknown {
		t.Fatalf("pending: %+v", res.Pending)
	}
	key := res.Pending[0].Key
	if err := durable.Reconcile(context.Background(), st, "effect-crash", key, durable.Verdict{Applied: true, Result: "seen"}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(context.Background(), st, "effect-crash", crashed)
	if err != nil || res.Status != durable.StatusDone || res.Out != "seen" {
		t.Fatalf("reconciled: %+v %v", res, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("applied effect re-ran %d times", calls.Load())
	}
}

func TestReconcileExactDuplicateRetry(t *testing.T) {
	st := log.NewMemory()
	var cancel context.CancelFunc
	crash := func(c durable.Ctx) (string, error) {
		return durable.Effect(c, "charge", nil, func(ctx context.Context) (string, error) {
			cancel()
			return "", context.Canceled
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, _ = durable.Run(ctx, st, "reconcile-retry", crash)
	res, err := durable.Run(context.Background(), st, "reconcile-retry", crash)
	if err != nil || res.Status != durable.StatusOutcomeUnknown || len(res.Pending) != 1 {
		t.Fatalf("unknown: %+v %v", res, err)
	}
	key := res.Pending[0].Key
	first := durable.Verdict{Applied: true, Result: map[string]any{"n": json.Number("1.2e1")}, Note: "observed externally"}
	if err := durable.Reconcile(context.Background(), st, "reconcile-retry", key, first); err != nil {
		t.Fatal(err)
	}
	// At-least-once delivery can retry the same operator verdict after a crash.
	// Object member order and mathematically equivalent JSON number spellings do
	// not make it a different audit decision.
	retry := durable.Verdict{Applied: true, Result: map[string]any{"n": json.Number("12")}, Note: "observed externally"}
	if err := durable.Reconcile(context.Background(), st, "reconcile-retry", key, retry); err != nil {
		t.Fatalf("exact reconcile retry: %v", err)
	}
	h, err := st.Open(context.Background(), "reconcile-retry", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(context.Background(), h)
	_ = h.Close()
	if err != nil {
		t.Fatal(err)
	}
	reconciles := 0
	for _, entry := range entries {
		if log.Reconcile.Is(entry) {
			reconciles++
		}
	}
	if reconciles != 1 {
		t.Fatalf("exact retry wrote %d reconcile entries, want 1", reconciles)
	}
	conflict := retry
	conflict.Note = "different audit note"
	if err := durable.Reconcile(context.Background(), st, "reconcile-retry", key, conflict); err == nil {
		t.Fatal("conflicting reconcile verdict was accepted")
	}
}

func TestReconcileWriteIDDoesNotDecideRerunOutcome(t *testing.T) {
	st := log.NewMemory()
	var cancel context.CancelFunc
	crash := func(c durable.Ctx) (string, error) {
		return durable.Effect(c, "charge", nil, func(ctx context.Context) (string, error) {
			cancel()
			return "", context.Canceled
		})
	}
	firstCtx, firstCancel := context.WithCancel(context.Background())
	defer firstCancel()
	cancel = firstCancel
	_, _ = durable.Run(firstCtx, st, "reconcile-write-id", crash)
	res, err := durable.Run(context.Background(), st, "reconcile-write-id", crash)
	if err != nil || res.Status != durable.StatusOutcomeUnknown || len(res.Pending) != 1 {
		t.Fatalf("first unknown: %+v %v", res, err)
	}
	key := res.Pending[0].Key
	verdict := durable.Verdict{Applied: false, Note: "not observed", WriteID: "run-1"}
	if err := durable.Reconcile(context.Background(), st, "reconcile-write-id", key, verdict); err != nil {
		t.Fatal(err)
	}
	// The rerun starts the same effect key again and crashes before its outcome.
	// A redelivery of the original queued write must not apply the old verdict
	// to this new outcome merely because the key and verdict bytes match.
	secondCtx, secondCancel := context.WithCancel(context.Background())
	defer secondCancel()
	cancel = secondCancel
	_, _ = durable.Run(secondCtx, st, "reconcile-write-id", crash)
	res, err = durable.Run(context.Background(), st, "reconcile-write-id", crash)
	if err != nil || res.Status != durable.StatusOutcomeUnknown || len(res.Pending) != 1 {
		t.Fatalf("second unknown: %+v %v", res, err)
	}
	if err := durable.Reconcile(context.Background(), st, "reconcile-write-id", key, verdict); err != nil {
		t.Fatalf("same write id redelivery: %v", err)
	}
	conflict := verdict
	conflict.Note = "different"
	if err := durable.Reconcile(context.Background(), st, "reconcile-write-id", key, conflict); err == nil {
		t.Fatal("conflicting verdict with the same write id was accepted")
	}
	h, err := st.Open(context.Background(), "reconcile-write-id", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(context.Background(), h)
	_ = h.Close()
	if err != nil {
		t.Fatal(err)
	}
	reconciles := 0
	for _, entry := range entries {
		if log.Reconcile.Is(entry) {
			reconciles++
		}
	}
	if reconciles != 1 {
		t.Fatalf("write-id redelivery produced %d reconcile entries, want 1", reconciles)
	}
}

func TestEffectRerunVerdict(t *testing.T) {
	st := log.NewMemory()
	var calls atomic.Int32
	var cancel context.CancelFunc
	fn := func(c durable.Ctx) (int, error) {
		return durable.Effect(c, "send", nil, func(ctx context.Context) (int, error) {
			n := int(calls.Add(1))
			cancel()
			return n, context.Canceled
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, _ = durable.Run(ctx, st, "t", fn)
	res, err := durable.Run(context.Background(), st, "t", fn)
	if err != nil || res.Status != durable.StatusOutcomeUnknown || len(res.Pending) != 1 {
		t.Fatalf("unknown: %+v %v", res, err)
	}
	if err := durable.Reconcile(context.Background(), st, "t", res.Pending[0].Key, durable.Verdict{Applied: false}); err != nil {
		t.Fatal(err)
	}
	calls.Store(10)
	complete := func(c durable.Ctx) (int, error) {
		return durable.Effect(c, "send", nil, func(ctx context.Context) (int, error) {
			return int(calls.Add(1)), nil
		})
	}
	res, err = durable.Run(context.Background(), st, "t", complete)
	if err != nil || res.Status != durable.StatusDone || res.Out != 11 {
		t.Fatalf("rerun: %+v %v", res, err)
	}
}

func TestChildPauseResumeAndReplay(t *testing.T) {
	st := log.NewMemory()
	var childCalls atomic.Int32
	child := func(c durable.Ctx) (string, error) {
		if _, err := durable.Step(c, "child-work", func(context.Context) (bool, error) {
			childCalls.Add(1)
			return true, nil
		}); err != nil {
			return "", err
		}
		return durable.Await[string](c, "child-answer", "answer?")
	}
	parent := func(c durable.Ctx) (string, error) {
		return durable.Child(c, "sub", "child-thread", child)
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, "parent", parent)
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("parent first: %+v %v", res, err)
	}
	if len(res.Pending) != 1 || res.Pending[0].Child != "child-thread" || len(res.Pending[0].Children) != 1 {
		t.Fatalf("pending: %+v", res.Pending)
	}
	if err := durable.Resume(ctx, st, "child-thread", map[string]any{"child-answer": "done"}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(ctx, st, "parent", parent)
	if err != nil || res.Status != durable.StatusDone || res.Out != "done" {
		t.Fatalf("parent resumed: %+v %v", res, err)
	}
	res, err = durable.Run(ctx, st, "parent", parent)
	if err != nil || res.Status != durable.StatusDone || res.Out != "done" {
		t.Fatalf("parent replay: %+v %v", res, err)
	}
	if got := childCalls.Load(); got != 1 {
		t.Fatalf("child work calls = %d, want 1", got)
	}
}

func TestVersionPinsExistingThreads(t *testing.T) {
	st := log.NewMemory()
	old := func(c durable.Ctx) (int, error) {
		return durable.Version(c, "change", 1, 1), nil
	}
	res, err := durable.Run(context.Background(), st, "t", old)
	if err != nil || res.Out != 1 {
		t.Fatalf("first: %+v %v", res, err)
	}
	updated := func(c durable.Ctx) (int, error) {
		return durable.Version(c, "change", 1, 2), nil
	}
	res, err = durable.Run(context.Background(), st, "t", updated)
	if err != nil || res.Out != 1 {
		t.Fatalf("existing thread: %+v %v", res, err)
	}
	res, err = durable.Run(context.Background(), st, "new", updated)
	if err != nil || res.Out != 2 {
		t.Fatalf("new thread: %+v %v", res, err)
	}
	incompatible := func(c durable.Ctx) (int, error) {
		return durable.Version(c, "change", 2, 2), nil
	}
	if _, err := durable.Run(context.Background(), st, "t", incompatible); !errors.Is(err, durable.ErrNondeterministic) {
		t.Fatalf("incompatible: %v", err)
	}
}

func TestVersionConcurrentInitialization(t *testing.T) {
	st := log.NewMemory()
	fn := func(c durable.Ctx) (int, error) {
		// The gate makes the first check/append critical sections overlap instead
		// of depending on scheduler luck. Version pins are thread-wide metadata,
		// so concurrent gated tools must still write exactly one record.
		gate := make(chan struct{})
		futures := make([]durable.Future[int], 0, 16)
		for i := 0; i < 16; i++ {
			futures = append(futures, durable.Go(c, fmt.Sprint("worker", i), func(c durable.Ctx) (int, error) {
				<-gate
				return durable.Version(c, "change", 1, 2), nil
			}))
		}
		close(gate)
		total := 0
		for i := range futures {
			v, err := futures[i].Wait()
			if err != nil {
				return 0, err
			}
			total += v
		}
		return total, nil
	}
	res, err := durable.Run(context.Background(), st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != 32 {
		t.Fatalf("concurrent version init: %+v %v", res, err)
	}
	res, err = durable.Run(context.Background(), st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != 32 {
		t.Fatalf("version replay: %+v %v", res, err)
	}
}

func TestSnapshotsRecoverSameResult(t *testing.T) {
	st := log.NewMemory()
	var calls atomic.Int32
	fn := func(c durable.Ctx) (int, error) {
		total := 0
		for i := 0; i < 6; i++ {
			n := i
			v, err := durable.Step(c, "item", func(context.Context) (int, error) {
				calls.Add(1)
				return n, nil
			})
			if err != nil {
				return 0, err
			}
			total += v
		}
		return total, nil
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, "t", fn, durable.WithSnapshotEvery(1))
	if err != nil || res.Status != durable.StatusDone || res.Out != 15 {
		t.Fatalf("first: %+v %v", res, err)
	}
	res, err = durable.Run(ctx, st, "t", fn, durable.WithSnapshotEvery(1))
	if err != nil || res.Status != durable.StatusDone || res.Out != 15 {
		t.Fatalf("replay: %+v %v", res, err)
	}
	if got := calls.Load(); got != 6 {
		t.Fatalf("calls = %d, want 6", got)
	}
	h, err := st.Open(ctx, "t", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	es, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	var snaps int
	for _, e := range es {
		if e.Type == log.Snapshot.Name() {
			snaps++
		}
	}
	if snaps == 0 {
		t.Fatal("no snapshot entries")
	}
}

func TestNondeterministicStepChangeIsRejected(t *testing.T) {
	st := log.NewMemory()
	first := func(c durable.Ctx) (bool, error) {
		return durable.Step(c, "a", func(context.Context) (bool, error) { return true, nil })
	}
	if _, err := durable.Run(context.Background(), st, "t", first); err != nil {
		t.Fatal(err)
	}
	changed := func(c durable.Ctx) (bool, error) {
		return durable.Step(c, "b", func(context.Context) (bool, error) { return true, nil })
	}
	if _, err := durable.Run(context.Background(), st, "t", changed); !errors.Is(err, durable.ErrNondeterministic) {
		t.Fatalf("changed workflow: %v", err)
	}
}

func TestParallelPauseLetsOtherBranchFinish(t *testing.T) {
	st := log.NewMemory()
	var workCalls atomic.Int32
	fn := func(c durable.Ctx) (int, error) {
		waiter := durable.Go(c, "waiter", func(c durable.Ctx) (int, error) {
			return durable.Await[int](c, "answer", nil)
		})
		worker := durable.Go(c, "worker", func(c durable.Ctx) (int, error) {
			return durable.Step(c, "work", func(context.Context) (int, error) {
				workCalls.Add(1)
				return 7, nil
			})
		})
		a, err := waiter.Wait()
		if err != nil {
			return 0, err
		}
		b, err := worker.Wait()
		if err != nil {
			return 0, err
		}
		return a + b, nil
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first: %+v %v", res, err)
	}
	if got := workCalls.Load(); got != 1 {
		t.Fatalf("worker calls after pause = %d, want 1", got)
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"answer": 5}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != 12 {
		t.Fatalf("resumed: %+v %v", res, err)
	}
	if got := workCalls.Load(); got != 1 {
		t.Fatalf("worker calls after replay = %d, want 1", got)
	}
}

func TestUnwaitedFutureErrorFailsRun(t *testing.T) {
	st := log.NewMemory()
	boom := errors.New("boom")
	fn := func(c durable.Ctx) (bool, error) {
		durable.Go(c, "failing", func(c durable.Ctx) (bool, error) {
			return false, boom
		})
		return true, nil
	}
	if _, err := durable.Run(context.Background(), st, "t", fn); !errors.Is(err, boom) {
		t.Fatalf("run error = %v, want boom", err)
	}
}

func TestDurabilityModes(t *testing.T) {
	for _, mode := range []durable.Durability{durable.DurabilitySync, durable.DurabilityAsync, durable.DurabilityExit} {
		t.Run(string(mode), func(t *testing.T) {
			st := log.NewMemory()
			fn := func(c durable.Ctx) (int, error) {
				return durable.Step(c, "one", func(context.Context) (int, error) { return 1, nil })
			}
			res, err := durable.Run(context.Background(), st, "t", fn, durable.WithDurability(mode))
			if err != nil || res.Status != durable.StatusDone || res.Out != 1 {
				t.Fatalf("run: %+v %v", res, err)
			}
		})
	}
}

func TestStepRetryTimeoutAndCache(t *testing.T) {
	st := log.NewMemory()
	var calls atomic.Int32
	fn := func(c durable.Ctx) (int, error) {
		return durable.Step(c, "flaky", func(ctx context.Context) (int, error) {
			if calls.Add(1) < 3 {
				return 0, errors.New("try again")
			}
			return 9, nil
		}, durable.Retry(durable.RetryPolicy{MaxAttempts: 3, InitialInterval: time.Millisecond}), durable.Timeout(time.Second), durable.Cache(time.Minute, "flaky-cache"))
	}
	res, err := durable.Run(context.Background(), st, "t", fn)
	if err != nil || res.Out != 9 || calls.Load() != 3 {
		t.Fatalf("retry: %+v calls=%d err=%v", res, calls.Load(), err)
	}

	calls.Store(0)
	cached := func(c durable.Ctx) (int, error) {
		return durable.Step(c, "flaky", func(ctx context.Context) (int, error) {
			calls.Add(1)
			return 0, errors.New("must not run")
		}, durable.Cache(time.Minute, "flaky-cache"))
	}
	res, err = durable.Run(context.Background(), st, "other", cached)
	if err != nil || res.Out != 9 || calls.Load() != 0 {
		t.Fatalf("cache: %+v calls=%d err=%v", res, calls.Load(), err)
	}
}

func TestStepRetryReusesNestedEffect(t *testing.T) {
	st := log.NewMemory()
	var attempts, effects atomic.Int32
	work := func(c durable.Ctx) (bool, error) {
		return durable.Step(c, "outer", func(ctx context.Context) (bool, error) {
			dc := ctx.(durable.Ctx)
			if _, err := durable.Effect(dc, "charge", nil, func(context.Context) (bool, error) {
				effects.Add(1)
				return true, nil
			}); err != nil {
				return false, err
			}
			if attempts.Add(1) == 1 {
				return false, errors.New("transient node failure")
			}
			return true, nil
		}, durable.Retry(durable.RetryPolicy{MaxAttempts: 2, InitialInterval: time.Millisecond}))
	}
	res, err := durable.Run(context.Background(), st, "retry-effect", work)
	if err != nil || res.Status != durable.StatusDone || !res.Out {
		t.Fatalf("%+v %v", res, err)
	}
	if attempts.Load() != 2 || effects.Load() != 1 {
		t.Fatalf("attempts=%d effects=%d, want 2 and 1", attempts.Load(), effects.Load())
	}
}

func TestMultitaskReject(t *testing.T) {
	st := log.NewMemory()
	release := make(chan struct{})
	started := make(chan struct{})
	fn := func(c durable.Ctx) (bool, error) {
		close(started)
		<-release
		return true, nil
	}
	ctx := context.Background()
	done := make(chan error, 1)
	go func() {
		_, err := durable.Run(ctx, st, "t", fn)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first run did not start")
	}
	if _, err := durable.Run(ctx, st, "t", func(c durable.Ctx) (bool, error) { return true, nil }); !errors.Is(err, durable.ErrThreadBusy) {
		t.Fatalf("second run error = %v, want ErrThreadBusy", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAnsweredAwaitStillChecksPrompt(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	fn := func(prompt string) func(durable.Ctx) (int, error) {
		return func(c durable.Ctx) (int, error) {
			return durable.Await[int](c, "answer", prompt)
		}
	}
	res, err := durable.Run(ctx, st, "t", fn("old"))
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first: %+v %v", res, err)
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"answer": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := durable.Run(ctx, st, "t", fn("new")); !errors.Is(err, durable.ErrNondeterministic) {
		t.Fatalf("changed prompt error = %v, want ErrNondeterministic", err)
	}
	res, err = durable.Run(ctx, st, "t", fn("old"))
	if err != nil || res.Status != durable.StatusDone || res.Out != 1 {
		t.Fatalf("same prompt: %+v %v", res, err)
	}
}

func TestAnsweredAwaitInsideMemoizedStepReplays(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	work := func(c durable.Ctx) (int, error) {
		return durable.Step(c, "approval", func(ctx context.Context) (int, error) {
			dc := ctx.(durable.Ctx)
			return durable.Await[int](dc, "approve", nil)
		})
	}
	res, err := durable.Run(ctx, st, "t", work)
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first: %+v %v", res, err)
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"approve": 3}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		res, err = durable.Run(ctx, st, "t", work)
		if err != nil || res.Status != durable.StatusDone || res.Out != 3 {
			t.Fatalf("run %d: %+v %v", i, res, err)
		}
	}
}

func TestOmittedAnsweredRootAwaitIsRejected(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	waiting := func(c durable.Ctx) (int, error) { return durable.Await[int](c, "answer", nil) }
	if _, err := durable.Run(ctx, st, "t", waiting); err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"answer": 1}); err != nil {
		t.Fatal(err)
	}
	omitting := func(durable.Ctx) (int, error) { return 0, nil }
	if _, err := durable.Run(ctx, st, "t", omitting); !errors.Is(err, durable.ErrNondeterministic) {
		t.Fatalf("omitted answered await err = %v", err)
	}
}

func TestChildUserErrorIsMemoizedButSystemErrorIsNot(t *testing.T) {
	ctx := context.Background()

	st := log.NewMemory()
	var userCalls atomic.Int32
	boom := errors.New("child boom")
	userChild := func(c durable.Ctx) (int, error) {
		userCalls.Add(1)
		return 0, boom
	}
	userParent := func(c durable.Ctx) (int, error) {
		return durable.Child(c, "child", "child-user", userChild)
	}
	_, err := durable.Run(ctx, st, "parent-user", userParent)
	if !errors.Is(err, boom) {
		t.Fatalf("first child user error = %v", err)
	}
	_, err = durable.Run(ctx, st, "parent-user", userParent)
	var de *durable.Error
	if !errors.As(err, &de) || de.Message != boom.Error() || userCalls.Load() != 1 {
		t.Fatalf("replayed child user error = %v calls=%d", err, userCalls.Load())
	}

	st = log.NewMemory()
	var systemCalls atomic.Int32
	systemChild := func(c durable.Ctx) (int, error) {
		systemCalls.Add(1)
		return durable.Step(c, "", func(context.Context) (int, error) { return 1, nil })
	}
	systemParent := func(c durable.Ctx) (int, error) {
		return durable.Child(c, "child", "child-system", systemChild)
	}
	_, firstErr := durable.Run(ctx, st, "parent-system", systemParent)
	_, secondErr := durable.Run(ctx, st, "parent-system", systemParent)
	if firstErr == nil || secondErr == nil || systemCalls.Load() != 2 {
		t.Fatalf("system errors must not be memoized: first=%v second=%v calls=%d", firstErr, secondErr, systemCalls.Load())
	}
}

func TestMultitaskEnqueueWaitsForOwnership(t *testing.T) {
	st := log.NewMemory()
	release := make(chan struct{})
	started := make(chan struct{})
	first := func(c durable.Ctx) (bool, error) {
		close(started)
		<-release
		return true, nil
	}
	ctx := context.Background()
	firstDone := make(chan error, 1)
	go func() {
		_, err := durable.Run(ctx, st, "t", first)
		firstDone <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first run did not start")
	}
	secondDone := make(chan error, 1)
	go func() {
		_, err := durable.Run(ctx, st, "t", func(c durable.Ctx) (bool, error) { return true, nil }, durable.WithMultitask(durable.MultitaskEnqueue))
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		t.Fatalf("enqueue finished before ownership was released: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}
}

func TestMaxConcurrency(t *testing.T) {
	st := log.NewMemory()
	var running, peak atomic.Int32
	fn := func(c durable.Ctx) (bool, error) {
		fs := make([]durable.Future[bool], 8)
		for i := range fs {
			fs[i] = durable.Go(c, fmt.Sprint("w", i), func(c durable.Ctx) (bool, error) {
				n := running.Add(1)
				for {
					old := peak.Load()
					if n <= old || peak.CompareAndSwap(old, n) {
						break
					}
				}
				time.Sleep(5 * time.Millisecond)
				running.Add(-1)
				return true, nil
			})
		}
		for _, f := range fs {
			if _, err := f.Wait(); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	res, err := durable.Run(context.Background(), st, "t", fn, durable.WithMaxConcurrency(2))
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("run: %+v %v", res, err)
	}
	if got := peak.Load(); got > 2 {
		t.Fatalf("peak concurrency %d, want <= 2", got)
	}
}

func TestCompletedChildStillChecksThreadBinding(t *testing.T) {
	st := log.NewMemory()
	child := func(c durable.Ctx) (int, error) { return 1, nil }
	fn := func(thread string) func(durable.Ctx) (int, error) {
		return func(c durable.Ctx) (int, error) {
			return durable.Child(c, "child", thread, child)
		}
	}
	res, err := durable.Run(context.Background(), st, "parent", fn("child-a"))
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("first: %+v %v", res, err)
	}
	if _, err := durable.Run(context.Background(), st, "parent", fn("child-b")); !errors.Is(err, durable.ErrNondeterministic) {
		t.Fatalf("changed child thread error = %v, want ErrNondeterministic", err)
	}
}

func TestNestedUnwaitedFutureCompletesBeforeRun(t *testing.T) {
	st := log.NewMemory()
	var done atomic.Bool
	fn := func(c durable.Ctx) (bool, error) {
		durable.Go(c, "outer", func(c durable.Ctx) (bool, error) {
			durable.Go(c, "inner", func(c durable.Ctx) (bool, error) {
				return durable.Step(c, "work", func(context.Context) (bool, error) {
					done.Store(true)
					return true, nil
				})
			})
			return true, nil
		})
		return true, nil
	}
	res, err := durable.Run(context.Background(), st, "t", fn)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("run: %+v %v", res, err)
	}
	if !done.Load() {
		t.Fatal("nested future was still running when Run returned")
	}
}

func TestNestedFutureDoesNotDeadlockAtConcurrencyLimit(t *testing.T) {
	st := log.NewMemory()
	fn := func(c durable.Ctx) (int, error) {
		outer := durable.Go(c, "outer", func(c durable.Ctx) (int, error) {
			inner := durable.Go(c, "inner", func(c durable.Ctx) (int, error) { return 2, nil })
			return inner.Wait()
		})
		return outer.Wait()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	res, err := durable.Run(ctx, st, "t", fn, durable.WithMaxConcurrency(1))
	if err != nil || res.Status != durable.StatusDone || res.Out != 2 {
		t.Fatalf("run: %+v %v", res, err)
	}
}

func TestRenamedEffectIsRejectedBeforeExecution(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	var oldCalls, newCalls atomic.Int32
	oldFn := func(c durable.Ctx) (int, error) {
		return durable.Effect(c, "charge", nil, func(context.Context) (int, error) {
			oldCalls.Add(1)
			return 1, nil
		})
	}
	res, err := durable.Run(ctx, st, "t", oldFn)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("first: %+v %v", res, err)
	}
	renamed := func(c durable.Ctx) (int, error) {
		return durable.Effect(c, "refund", nil, func(context.Context) (int, error) {
			newCalls.Add(1)
			return 2, nil
		})
	}
	if _, err := durable.Run(ctx, st, "t", renamed); !errors.Is(err, durable.ErrNondeterministic) {
		t.Fatalf("renamed effect error = %v, want ErrNondeterministic", err)
	}
	if newCalls.Load() != 0 {
		t.Fatalf("renamed effect executed %d times before rejection", newCalls.Load())
	}
	res, err = durable.Run(ctx, st, "t", oldFn)
	if err != nil || res.Status != durable.StatusDone || res.Out != 1 {
		t.Fatalf("restored workflow: %+v %v", res, err)
	}
}

func TestRenamedGoIsRejectedBeforeStarting(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	var newCalls atomic.Int32
	oldFn := func(c durable.Ctx) (int, error) {
		f := durable.Go(c, "worker", func(c durable.Ctx) (int, error) {
			return durable.Step(c, "work", func(context.Context) (int, error) { return 1, nil })
		})
		return f.Wait()
	}
	res, err := durable.Run(ctx, st, "t", oldFn)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("first: %+v %v", res, err)
	}
	renamed := func(c durable.Ctx) (int, error) {
		f := durable.Go(c, "renamed", func(c durable.Ctx) (int, error) {
			newCalls.Add(1)
			return 2, nil
		})
		return f.Wait()
	}
	if _, err := durable.Run(ctx, st, "t", renamed); !errors.Is(err, durable.ErrNondeterministic) {
		t.Fatalf("renamed go error = %v, want ErrNondeterministic", err)
	}
	if newCalls.Load() != 0 {
		t.Fatalf("renamed Go started %d times before rejection", newCalls.Load())
	}
}

func TestVersionedInsertionKeepsOldThreadOnOldPath(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	var effects atomic.Int32
	oldFn := func(c durable.Ctx) (int, error) {
		return durable.Step(c, "before", func(context.Context) (int, error) { return 1, nil })
	}
	res, err := durable.Run(ctx, st, "t", oldFn)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("first: %+v %v", res, err)
	}
	updated := func(c durable.Ctx) (int, error) {
		v, err := durable.Step(c, "before", func(context.Context) (int, error) { return 1, nil })
		if err != nil {
			return 0, err
		}
		if durable.Version(c, "insert-effect", 1, 2) == 2 {
			e, err := durable.Effect(c, "new-effect", nil, func(context.Context) (int, error) {
				effects.Add(1)
				return 2, nil
			})
			if err != nil {
				return 0, err
			}
			v += e
		}
		return v, nil
	}
	res, err = durable.Run(ctx, st, "t", updated)
	if err != nil || res.Status != durable.StatusDone || res.Out != 1 || effects.Load() != 0 {
		t.Fatalf("old thread: %+v effects=%d err=%v", res, effects.Load(), err)
	}
	res, err = durable.Run(ctx, st, "new", updated)
	if err != nil || res.Status != durable.StatusDone || res.Out != 3 || effects.Load() != 1 {
		t.Fatalf("new thread: %+v effects=%d err=%v", res, effects.Load(), err)
	}
}

func TestPositionCheckSurvivesSnapshotRecovery(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	var calls atomic.Int32
	oldFn := func(c durable.Ctx) (int, error) {
		return durable.Effect(c, "charge", nil, func(context.Context) (int, error) { return 1, nil })
	}
	res, err := durable.Run(ctx, st, "t", oldFn, durable.WithSnapshotEvery(1))
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("first: %+v %v", res, err)
	}
	renamed := func(c durable.Ctx) (int, error) {
		return durable.Effect(c, "refund", nil, func(context.Context) (int, error) {
			calls.Add(1)
			return 2, nil
		})
	}
	if _, err := durable.Run(ctx, st, "t", renamed, durable.WithSnapshotEvery(1)); !errors.Is(err, durable.ErrNondeterministic) {
		t.Fatalf("renamed effect error = %v, want ErrNondeterministic", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("renamed effect executed after snapshot recovery")
	}
}

func TestStepEntriesCommitWithTheStepRecord(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	var calls atomic.Int32
	fn := func(c durable.Ctx) (int, error) {
		return durable.StepEntries(c, "write", func(context.Context) (int, []log.Entry, error) {
			calls.Add(1)
			msg := log.Message.MustNew(schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}})
			return 7, []log.Entry{msg}, nil
		})
	}
	res, err := durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != 7 {
		t.Fatalf("first: %+v %v", res, err)
	}
	res, err = durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != 7 || calls.Load() != 1 {
		t.Fatalf("replay: %+v calls=%d err=%v", res, calls.Load(), err)
	}
	h, err := st.Open(ctx, "t", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	es, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	mi, si := -1, -1
	for i, e := range es {
		if e.Type == log.Message.Name() {
			mi = i
		}
		if e.Type == log.Step.Name() {
			si = i
		}
	}
	if mi < 0 || si < 0 || mi > si {
		t.Fatalf("message index %d step index %d in %+v", mi, si, es)
	}
}

func TestNestedAwaitPauseIsReportedOnce(t *testing.T) {
	st := log.NewMemory()
	fn := func(c durable.Ctx) (bool, error) {
		f := durable.Go(c, "wait", func(c durable.Ctx) (bool, error) {
			return durable.Await[bool](c, "answer", nil)
		})
		return f.Wait()
	}
	res, err := durable.Run(context.Background(), st, "t", fn)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != durable.StatusPaused || len(res.Pending) != 1 || res.Pending[0].Key != "answer" {
		t.Fatalf("pending duplicated or wrong: %+v", res)
	}
}

func TestSystemStepErrorIsNotMemoized(t *testing.T) {
	ctx := context.Background()
	st := log.NewMemory()
	boom := errors.New("boom")
	var calls atomic.Int32
	fn := func(c durable.Ctx) (bool, error) {
		return durable.Step(c, "work", func(context.Context) (bool, error) {
			if calls.Add(1) == 1 {
				return false, durable.System(boom)
			}
			return true, nil
		})
	}
	_, err := durable.Run(ctx, st, "system-step", fn)
	if !errors.Is(err, boom) {
		t.Fatalf("first err %v", err)
	}
	res, err := durable.Run(ctx, st, "system-step", fn)
	if err != nil || res.Status != durable.StatusDone || calls.Load() != 2 {
		t.Fatalf("second res %+v err=%v calls=%d", res, err, calls.Load())
	}
}

func TestSystemEffectErrorLeavesOutcomeUnknown(t *testing.T) {
	ctx := context.Background()
	st := log.NewMemory()
	boom := errors.New("boom")
	var calls atomic.Int32
	fn := func(c durable.Ctx) (string, error) {
		return durable.Effect(c, "send", nil, func(context.Context) (string, error) {
			calls.Add(1)
			return "", durable.System(boom)
		})
	}
	_, err := durable.Run(ctx, st, "system-effect", fn)
	if !errors.Is(err, boom) {
		t.Fatalf("first err %v", err)
	}
	res, err := durable.Run(ctx, st, "system-effect", fn)
	if err != nil || res.Status != durable.StatusOutcomeUnknown || len(res.Pending) != 1 {
		t.Fatalf("recovery res %+v err=%v", res, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("effect re-ran %d times", calls.Load())
	}
	if err := durable.Reconcile(ctx, st, "system-effect", res.Pending[0].Key, durable.Verdict{Applied: true, Result: "seen"}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(ctx, st, "system-effect", fn)
	if err != nil || res.Status != durable.StatusDone || res.Out != "seen" {
		t.Fatalf("reconciled res %+v err=%v", res, err)
	}
}

func TestNestedOperationsInsideStepReplay(t *testing.T) {
	st := log.NewMemory()
	ctx := context.Background()
	innerRuns, effectRuns := 0, 0
	work := func(c durable.Ctx) (string, error) {
		return durable.Step(c, "outer", func(ctx context.Context) (string, error) {
			dc, ok := ctx.(durable.Ctx)
			if !ok {
				return "", errors.New("step context is not durable")
			}
			v, err := durable.Step(dc, "inner", func(context.Context) (string, error) {
				innerRuns++
				return "inner", nil
			})
			if err != nil {
				return "", err
			}
			if _, err := durable.Effect(dc, "effect", nil, func(context.Context) (string, error) {
				effectRuns++
				return "effect", nil
			}); err != nil {
				return "", err
			}
			return v, nil
		})
	}
	for i := 0; i < 2; i++ {
		res, err := durable.Run(ctx, st, "nested", work)
		if err != nil || res.Out != "inner" {
			t.Fatalf("run %d: %q %v", i, res.Out, err)
		}
	}
	if innerRuns != 1 || effectRuns != 1 {
		t.Fatalf("inner ran %d times, effect ran %d times", innerRuns, effectRuns)
	}
}

func TestNestedEffectCancelRecoversUnknown(t *testing.T) {
	st := log.NewMemory()
	ctx, cancel := context.WithCancel(context.Background())
	runs := 0
	work := func(c durable.Ctx) (bool, error) {
		return durable.Step(c, "outer", func(ctx context.Context) (bool, error) {
			dc := ctx.(durable.Ctx)
			return durable.Effect(dc, "effect", nil, func(context.Context) (bool, error) {
				runs++
				cancel()
				return false, context.Canceled
			})
		})
	}
	_, err := durable.Run(ctx, st, "nested-cancel", work)
	if err == nil {
		t.Fatal("first run did not fail")
	}
	res, err := durable.Run(context.Background(), st, "nested-cancel", work)
	if err != nil {
		t.Fatalf("recovery err %v", err)
	}
	if res.Status != durable.StatusOutcomeUnknown || len(res.Pending) != 1 || !res.Pending[0].Unknown {
		t.Fatalf("res %+v", res)
	}
}

type testContextKey struct{}

func TestFromContextSurvivesStepTimeoutWrapper(t *testing.T) {
	st := log.NewMemory()
	res, err := durable.Run(context.Background(), st, "timeout-context", func(c durable.Ctx) (string, error) {
		return durable.Step(c, "outer", func(ctx context.Context) (string, error) {
			wrapped := context.WithValue(ctx, testContextKey{}, "user wrapper")
			dc, ok := durable.FromContext(wrapped)
			if !ok {
				return "", errors.New("no durable context")
			}
			if _, ok := dc.Deadline(); !ok {
				return "", errors.New("durable context lost step deadline")
			}
			return durable.Step(dc, "inner", func(context.Context) (string, error) { return "ok", nil })
		}, durable.Timeout(time.Second))
	})
	if err != nil || res.Out != "ok" {
		t.Fatalf("%+v %v", res, err)
	}
	h, err := st.Open(context.Background(), "timeout-context", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range entries {
		if sd, err := log.Step.Decode(e); err == nil && strings.Contains(sd.Key, "outer#1/inner#1") {
			found = true
		}
	}
	if !found {
		t.Fatal("inner step is not scoped beneath outer step")
	}
}
