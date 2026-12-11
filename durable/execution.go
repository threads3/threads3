package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/threads3/threads3/log"
)

type pauseSignal struct{ pending Pending }

// IsPause reports whether a recovered panic is durable control flow that
// must be re-panicked, not an ordinary failure.
func IsPause(v any) bool {
	_, ok := v.(interface{ DurablePause() })
	return ok
}

// DurablePause marks the panic as control flow rather than a node panic.
// Compatibility schedulers running kernel nodes must let it propagate.
func (p pauseSignal) DurablePause() {}

// System marks err as an infrastructure failure rather than a workflow
// outcome. A step or effect returning it is not memoized: a later Run retries
// the step after repair, while a started effect remains outcome-unknown until
// reconciliation.
func System(err error) error { return systemf(err) }

type systemError struct{ err error }

func (e *systemError) Error() string { return e.err.Error() }
func (e *systemError) Unwrap() error { return e.err }

func systemf(err error) error {
	if err == nil {
		return nil
	}
	var se *systemError
	if errors.As(err, &se) {
		return err
	}
	return &systemError{err: err}
}

// IsSystemError reports whether err is an infrastructure/replay failure rather
// than a workflow outcome. Such errors are never memoized as operation outcomes.
func IsSystemError(err error) bool { return isSystemError(err) }

func isSystemError(err error) bool {
	var se *systemError
	return errors.As(err, &se)
}

type execution struct {
	ctx          context.Context
	store        log.Store
	h            log.Handle
	hist         *history
	cfg          runConfig
	flusher      *flusher
	sem          chan struct{}
	initialEmpty bool
	delta        []log.Entry

	mu          sync.Mutex
	counts      map[string]int
	futures     []*futureBase
	encountered map[string]string
	// versionMu serializes the check-and-write in Version. Version pins are
	// thread-wide rather than scoped to one concurrent workflow branch, unlike
	// ordinary ordinal operation keys, so the generic append mutex alone is too
	// late to prevent two gated workers from both observing the pin as absent.
	versionMu sync.Mutex
}

func newExecution(ctx context.Context, st log.Store, h log.Handle, hist *history, cfg runConfig) *execution {
	ex := &execution{
		ctx: ctx, store: st, h: h, hist: hist, cfg: cfg, initialEmpty: hist.commits == 0,
		counts: map[string]int{}, encountered: map[string]string{},
	}
	if cfg.durability == DurabilityAsync {
		ex.flusher = newFlusher(h)
	}
	if cfg.maxConcurrency > 0 {
		ex.sem = make(chan struct{}, cfg.maxConcurrency)
	}
	return ex
}

func execute[Out any](ctx context.Context, ex *execution, fn func(Ctx) (Out, error)) (out Out, pauses []pauseSignal, err error) {
	defer func() {
		fpauses, ferr := ex.waitFutures()
		pauses = append(pauses, fpauses...)
		if err == nil {
			err = ferr
		}
		if r := recover(); r != nil {
			switch v := r.(type) {
			case pauseSignal:
				pauses = append(pauses, v)
				err = nil
			case error:
				err = v
			default:
				err = &PanicError{Value: v}
			}
		}
		if err == nil && len(pauses) == 0 {
			err = ex.checkCompleteReplay()
		}
	}()
	out, err = fn(Ctx{ctx: ctx, ex: ex})
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		err = systemf(err)
	}
	if err != nil && !isSystemError(err) {
		var ue *userError
		if !errors.As(err, &ue) {
			err = &userError{err: err}
		}
	}
	return out, nil, err
}

func (ex *execution) waitFutures() ([]pauseSignal, error) {
	var pauses []pauseSignal
	var first error
	for i := 0; ; i++ {
		ex.mu.Lock()
		if i >= len(ex.futures) {
			ex.mu.Unlock()
			return pauses, first
		}
		f := ex.futures[i]
		ex.mu.Unlock()
		<-f.done
		if f.consumed.Load() {
			continue
		}
		if f.pause != nil {
			pauses = append(pauses, *f.pause)
			continue
		}
		if f.err != nil && first == nil {
			first = f.err
		}
	}
}

func (ex *execution) track(f *futureBase) {
	ex.mu.Lock()
	ex.futures = append(ex.futures, f)
	ex.mu.Unlock()
}

func (ex *execution) futureCount() int {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	return len(ex.futures)
}

func (ex *execution) quiesceScope(scope string, start int) {
	for i := start; ; i++ {
		ex.mu.Lock()
		if i >= len(ex.futures) {
			ex.mu.Unlock()
			return
		}
		f := ex.futures[i]
		ex.mu.Unlock()
		if f.scope == scope || strings.HasPrefix(f.scope, scope+"/") {
			<-f.done
		}
	}
}

func (ex *execution) countSnapshot(scope string) map[string]int {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	out := map[string]int{}
	prefix := scope + "/"
	for name, n := range ex.counts {
		if name == scope || strings.HasPrefix(name, prefix) {
			out[name] = n
		}
	}
	return out
}

func (ex *execution) restoreCounts(scope string, snap map[string]int) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	prefix := scope + "/"
	for name := range ex.counts {
		if name == scope || strings.HasPrefix(name, prefix) {
			delete(ex.counts, name)
		}
	}
	for name, n := range snap {
		ex.counts[name] = n
	}
}

func (ex *execution) nextKey(scope, name string) (string, error) {
	if name == "" {
		return "", errors.New("durable: empty operation name")
	}
	if strings.ContainsAny(name, "/#") {
		return "", fmt.Errorf("durable: operation name %q contains '/' or '#'", name)
	}
	base := name
	if scope != "" {
		base = scope + "/" + name
	}
	ex.mu.Lock()
	n := ex.counts[scope]
	ex.counts[scope] = n + 1
	ex.mu.Unlock()
	return fmt.Sprintf("%s#%d", base, n+1), nil
}

func (ex *execution) encounter(key, kind string) error {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	if prev, ok := ex.encountered[key]; ok && prev != kind {
		return systemf(fmt.Errorf("%w: key %q is both %s and %s", ErrNondeterministic, key, prev, kind))
	}
	ex.encountered[key] = kind
	if pos, ok := keyPosition(key); ok {
		if rec, exists := ex.hist.positions[pos]; exists && rec.Key != key {
			return systemf(fmt.Errorf("%w: position %s recorded as %s %q, used as %s %q", ErrNondeterministic, pos, rec.Kind, rec.Key, kind, key))
		}
	}
	if recorded := ex.hist.kind(key); recorded != "" && recorded != kind {
		return systemf(fmt.Errorf("%w: key %q recorded as %s, used as %s", ErrNondeterministic, key, recorded, kind))
	}
	return nil
}

func (ex *execution) stepData(key string) (log.StepData, bool) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	v, ok := ex.hist.steps[key]
	return v, ok
}

func (ex *execution) goData(key string) (log.GoData, bool) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	v, ok := ex.hist.gos[key]
	return v, ok
}

func (ex *execution) awaitData(key string) (log.AwaitData, bool) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	v, ok := ex.hist.awaits[key]
	return v, ok
}

func (ex *execution) resumeData(key string) (json.RawMessage, bool) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	v, ok := ex.hist.resumes[key]
	return v, ok
}

func (ex *execution) effectData(key string) effectHistory {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	return ex.hist.effects[key]
}

func (ex *execution) childData(key string) (log.ChildData, bool) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	v, ok := ex.hist.children[key]
	return v, ok
}

func (ex *execution) versionData(changeID string) (log.VersionData, bool) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	v, ok := ex.hist.versions[changeID]
	return v, ok
}

func (ex *execution) checkCompleteReplay() error {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	recorded := ex.hist.keys()
	keys := make([]string, 0, len(recorded))
	for key := range recorded {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if _, ok := ex.encountered[key]; ok {
			continue
		}
		covered := false
		if recorded[key] == "await" {
			if _, answered := ex.hist.resumes[key]; answered {
				scope := ex.hist.awaits[key].Scope
				for enc, kind := range ex.encountered {
					if kind == "step" && scope != "" && (scope == enc || strings.HasPrefix(scope, enc+"/")) {
						covered = true
						break
					}
				}
			}
			if covered {
				continue
			}
		}
		for enc, kind := range ex.encountered {
			if kind == "step" && strings.HasPrefix(key, enc+"/") {
				covered = true
				break
			}
		}
		if !covered {
			return systemf(fmt.Errorf("%w: recorded %s key %q was not reached", ErrNondeterministic, recorded[key], key))
		}
	}
	return nil
}

func countsCommit(e log.Entry) bool {
	switch e.Type {
	case log.Step.Name(), log.Go.Name(), log.Await.Name(), log.Resume.Name(), log.Effect.Name(), log.Reconcile.Name(), log.VersionChange.Name(), log.Child.Name():
		return true
	default:
		return false
	}
}

func (ex *execution) appendRecord(ctx context.Context, e log.Entry, forceSync bool) error {
	return ex.appendRecordBatch(ctx, e, nil, forceSync)
}

func (ex *execution) appendRecordBatch(ctx context.Context, e log.Entry, before []log.Entry, forceSync bool) error {
	if err := ex.flushErr(); err != nil {
		return systemf(err)
	}
	ex.mu.Lock()
	entries := make([]log.Entry, 0, len(before)+2)
	entries = append(entries, before...)
	entries = append(entries, e)
	commitCount := ex.hist.commits
	for _, ent := range entries {
		if countsCommit(ent) {
			commitCount++
		}
	}
	var batchDelta []log.Entry
	for _, ent := range entries {
		if countsCommit(ent) {
			batchDelta = append(batchDelta, ent)
		}
	}
	snapshotted := false
	if ex.cfg.snapshotEvery > 0 && commitCount%ex.cfg.snapshotEvery == 0 {
		delta := append(append([]log.Entry(nil), ex.delta...), batchDelta...)
		snap, err := incrementalSnapshotEntry(commitCount, delta)
		if err != nil {
			ex.mu.Unlock()
			return err
		}
		entries = append(entries, snap)
		snapshotted = true
	}
	if _, err := ex.h.Append(ctx, entries...); err != nil {
		ex.mu.Unlock()
		return systemf(err)
	}
	for _, ent := range entries {
		if err := ex.hist.foldEntry(ent); err != nil {
			ex.mu.Unlock()
			return systemf(err)
		}
	}
	if snapshotted {
		ex.delta = nil
	} else {
		ex.delta = append(ex.delta, batchDelta...)
	}
	ex.mu.Unlock()

	if forceSync || ex.cfg.durability == DurabilitySync {
		return systemf(ex.h.Flush(ctx))
	}
	if ex.cfg.durability == DurabilityAsync {
		return ex.flusher.request()
	}
	return nil
}

func (ex *execution) flushErr() error {
	if ex.flusher == nil {
		return nil
	}
	return ex.flusher.err()
}

func (ex *execution) finish() error {
	if ex.flusher != nil {
		if err := ex.flusher.finish(); err != nil {
			return err
		}
	}
	if ex.cfg.durability == DurabilityExit {
		return ex.h.Flush(context.WithoutCancel(ex.ctx))
	}
	return nil
}

type flusher struct {
	h    log.Handle
	req  chan struct{}
	done chan struct{}
	once sync.Once

	mu   sync.Mutex
	fail error
}

func newFlusher(h log.Handle) *flusher {
	f := &flusher{h: h, req: make(chan struct{}, 1), done: make(chan struct{})}
	go f.loop()
	return f
}

func (f *flusher) loop() {
	defer close(f.done)
	for range f.req {
		if err := f.h.Flush(context.Background()); err != nil {
			f.mu.Lock()
			if f.fail == nil {
				f.fail = err
			}
			f.mu.Unlock()
		}
	}
}

func (f *flusher) request() error {
	if err := f.err(); err != nil {
		return err
	}
	select {
	case f.req <- struct{}{}:
	default:
	}
	return nil
}

func (f *flusher) err() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fail
}

func (f *flusher) finish() error {
	f.once.Do(func() { close(f.req) })
	<-f.done
	return f.err()
}
