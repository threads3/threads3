package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// State is durable key/value state shared by a task's middleware
// (LangChain's state_schema): every write is persisted as a
// middleware.state event, so it survives restarts and spans the runs of
// one conversation. Values are JSON; keys are namespaced by middleware.
//
// Two kinds of writes exist. Set replaces the value. Update (a key with a
// reducer, see NewReducedKey) records only the delta; loading folds the
// deltas in event order through the key's reducer — so concurrent hooks
// (parallel tool calls each load and flush their own State) all count,
// where two Sets would lose one. Reducers must be pure and deterministic:
// the folded value is recomputed from the events on every load.
//
// Prefer the typed StateKey to the raw Get/Set.
type State struct {
	mu      sync.Mutex
	vals    map[string]json.RawMessage
	pending []StateWrite
	// a tool's view (scopedTo): reads see everything, writes go to the
	// parent and only under owner's namespace ("" = read-only)
	parent *State
	owner  string
}

// scopedTo is the view of s given to a tool: it may read all state but
// write only the namespace of the middleware that bundled it (owner), so a
// plain tool cannot reset another middleware's counters.
func (s *State) scopedTo(owner string) *State {
	if s == nil {
		return nil
	}
	return &State{parent: s, owner: owner}
}

func (s *State) writable(mw string) error {
	if s.parent != nil && mw != s.owner {
		if s.owner == "" {
			return fmt.Errorf("tools may only read middleware state (write to %s refused)", mw)
		}
		return fmt.Errorf("a tool of %s may only write its own middleware state (write to %s refused)", s.owner, mw)
	}
	return nil
}

// StateWrite is one persisted state write (a middleware.state event).
type StateWrite struct {
	Middleware string          `json:"middleware"`
	Key        string          `json:"key"`
	Value      json.RawMessage `json:"value,omitempty"`
	// Op is "" (set Value) or "reduce" (fold Delta through the key's reducer).
	Op    string          `json:"op,omitempty"`
	Delta json.RawMessage `json:"delta,omitempty"`
}

// maxStateValue bounds one stored value (after reduction).
const maxStateValue = 64 << 10

func stateKey(mw, key string) string { return mw + "/" + key }

// NewState returns an unpersisted State holding seed folded in order
// (tests, mwtest).
func NewState(seed ...StateWrite) *State {
	s := &State{vals: map[string]json.RawMessage{}}
	for _, w := range seed {
		s.apply(w)
	}
	return s
}

// Get decodes the value of mw's key into v; false when unset.
func (s *State) Get(mw, key string, v any) bool {
	if s == nil {
		return false
	}
	if s.parent != nil {
		return s.parent.Get(mw, key, v)
	}
	s.mu.Lock()
	raw, ok := s.vals[stateKey(mw, key)]
	s.mu.Unlock()
	return ok && json.Unmarshal(raw, v) == nil
}

// Set stores v (JSON, ≤64 KiB) under mw's key; it is persisted when the
// hook returns.
func (s *State) Set(mw, key string, v any) error {
	if s == nil {
		return nil
	}
	if err := s.writable(mw); err != nil {
		return err
	}
	if s.parent != nil {
		return s.parent.Set(mw, key, v)
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(raw) > maxStateValue {
		return fmt.Errorf("middleware state %s/%s exceeds 64 KiB", mw, key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.vals[stateKey(mw, key)] = raw
	s.pending = append(s.pending, StateWrite{Middleware: mw, Key: key, Value: raw})
	return nil
}

// reduce folds delta into mw's key through its registered reducer.
func (s *State) reduce(mw, key string, delta any) error {
	if s == nil {
		return nil
	}
	if err := s.writable(mw); err != nil {
		return err
	}
	if s.parent != nil {
		return s.parent.reduce(mw, key, delta)
	}
	r, ok := lookupReducer(mw, key)
	if !ok {
		return fmt.Errorf("middleware state %s/%s has no reducer", mw, key)
	}
	draw, err := json.Marshal(delta)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k := stateKey(mw, key)
	next, err := r(s.vals[k], draw)
	if err != nil {
		return err
	}
	if len(next) > maxStateValue {
		return fmt.Errorf("middleware state %s/%s exceeds 64 KiB", mw, key)
	}
	s.vals[k] = next
	s.pending = append(s.pending, StateWrite{Middleware: mw, Key: key, Op: "reduce", Delta: draw})
	return nil
}

// PendingWrites returns the writes not yet persisted, in order.
func (s *State) PendingWrites() []StateWrite {
	if s == nil {
		return nil
	}
	if s.parent != nil {
		return s.parent.PendingWrites()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]StateWrite(nil), s.pending...)
}

// apply folds one persisted write into the values (load path).
func (s *State) apply(w StateWrite) {
	k := stateKey(w.Middleware, w.Key)
	if w.Op != "reduce" {
		s.vals[k] = w.Value
		return
	}
	r, ok := lookupReducer(w.Middleware, w.Key)
	if !ok {
		return // the key's declaration is gone: keep the last value
	}
	if next, err := r(s.vals[k], w.Delta); err == nil && len(next) <= maxStateValue {
		s.vals[k] = next
	}
}

// ToolState returns the middleware state of a tool call (nil when the
// definition's chain uses no state). A tool reads all of it but writes
// only the namespace of the middleware that bundled it (MiddlewareTools);
// other tools are read-only. For typed keys:
//
//	n, _ := hits.Get(runtime.ToolState(c))
func ToolState(c tool.Call) *State {
	st, _ := c.State.(*State)
	return st
}

// ——— typed keys ———

// Reducer folds a delta into the current value (zero when unset). It must
// be pure: loading recomputes the value from every recorded delta.
type Reducer[T any] func(cur, delta T) T

// StateKey is a typed State key of one middleware.
type StateKey[T any] struct {
	mw, key string
	reduced bool
}

// NewStateKey declares a plain (Set-only) typed key.
func NewStateKey[T any](mw, key string) StateKey[T] {
	return StateKey[T]{mw: mw, key: key}
}

// NewReducedKey declares a typed key whose Update records deltas folded by
// r. Declare keys once (package-level vars): the reducer is registered
// process-wide so loading can fold the recorded deltas; declaring the same
// key twice panics.
func NewReducedKey[T any](mw, key string, r Reducer[T]) StateKey[T] {
	registerReducer(mw, key, func(cur, delta json.RawMessage) (json.RawMessage, error) {
		var c, d T
		if len(cur) > 0 {
			if err := json.Unmarshal(cur, &c); err != nil {
				return nil, err
			}
		}
		if err := json.Unmarshal(delta, &d); err != nil {
			return nil, err
		}
		return json.Marshal(r(c, d))
	})
	return StateKey[T]{mw: mw, key: key, reduced: true}
}

// Get returns the key's value; false when unset.
func (k StateKey[T]) Get(s *State) (T, bool) {
	var v T
	ok := s.Get(k.mw, k.key, &v)
	return v, ok
}

// Set replaces the value.
func (k StateKey[T]) Set(s *State, v T) error { return s.Set(k.mw, k.key, v) }

// Update folds delta into the value through the key's reducer.
func (k StateKey[T]) Update(s *State, delta T) error {
	if !k.reduced {
		return fmt.Errorf("middleware state %s/%s: Update needs a key declared with NewReducedKey", k.mw, k.key)
	}
	return s.reduce(k.mw, k.key, delta)
}

// Number is the constraint of ReduceSum.
type Number interface {
	~int | ~int32 | ~int64 | ~float64
}

// ReduceSum adds deltas (counters, budgets).
func ReduceSum[N Number]() Reducer[N] { return func(cur, d N) N { return cur + d } }

// ReduceAppend appends deltas, keeping the newest max elements (0 = all).
func ReduceAppend[E any](max int) Reducer[[]E] {
	return func(cur, d []E) []E {
		out := append(append([]E(nil), cur...), d...)
		if max > 0 && len(out) > max {
			out = out[len(out)-max:]
		}
		return out
	}
}

// ReduceMerge merges maps, the delta winning on shared keys.
func ReduceMerge[V any]() Reducer[map[string]V] {
	return func(cur, d map[string]V) map[string]V {
		out := make(map[string]V, len(cur)+len(d))
		for k, v := range cur {
			out[k] = v
		}
		for k, v := range d {
			out[k] = v
		}
		return out
	}
}

type rawReducer func(cur, delta json.RawMessage) (json.RawMessage, error)

var (
	reducerMu sync.RWMutex
	reducers  = map[string]rawReducer{}
)

func registerReducer(mw, key string, r rawReducer) {
	reducerMu.Lock()
	defer reducerMu.Unlock()
	k := stateKey(mw, key)
	if _, dup := reducers[k]; dup {
		panic("runtime.NewReducedKey: " + k + " declared twice")
	}
	reducers[k] = r
}

func lookupReducer(mw, key string) (rawReducer, bool) {
	reducerMu.RLock()
	defer reducerMu.RUnlock()
	r, ok := reducers[stateKey(mw, key)]
	return r, ok
}

// ——— persistence ———

// loadState rebuilds a task's middleware state from its runs' events.
// Each run's writes are cached with the last event seq read (events are
// append-only), so a call reads only the events added since — not the
// task's whole history every time.
func (e *Engine) loadState(ctx context.Context, scope, taskID, runID string) *State {
	st := NewState()
	runs := []string{runID}
	if taskID != "" {
		_ = e.readTx(ctx, func(tx store.Tx) error {
			if rs, err := tx.Runs().ListByTask(ctx, scope, taskID); err == nil && len(rs) > 0 {
				runs = runs[:0]
				for _, r := range rs {
					runs = append(runs, r.ID)
				}
			}
			return nil
		})
	}
	for _, id := range runs {
		for _, w := range e.stateCache.writes(ctx, e.store, scope, id) {
			st.apply(w)
		}
	}
	return st
}

// stateCache keeps each run's middleware.state writes and the last event
// seq read, bounded by run count (least recently used out).
type stateCache struct {
	mu   sync.Mutex
	runs map[string]*runWrites
	tick uint64
}

type runWrites struct {
	mu     sync.Mutex
	after  int64
	writes []StateWrite
	used   uint64
}

const maxCachedRuns = 4096

func (c *stateCache) entry(key string) *runWrites {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.runs == nil {
		c.runs = map[string]*runWrites{}
	}
	c.tick++
	r, ok := c.runs[key]
	if !ok {
		if len(c.runs) >= maxCachedRuns {
			var oldK string
			var old uint64 = ^uint64(0)
			for k, v := range c.runs {
				if v.used < old {
					oldK, old = k, v.used
				}
			}
			delete(c.runs, oldK)
		}
		r = &runWrites{}
		c.runs[key] = r
	}
	r.used = c.tick
	return r
}

// writes returns the run's state writes, reading only new events.
func (c *stateCache) writes(ctx context.Context, s store.Store, scope, runID string) []StateWrite {
	r := c.entry(scope + "\x00" + runID)
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		evs, err := s.ReadEvents(ctx, store.EventQuery{Scope: scope, RunID: runID, AfterSeq: r.after, Limit: 500})
		if err != nil {
			break
		}
		for _, ev := range evs {
			r.after = ev.Seq
			if ev.Type == schema.EventMiddlewareState {
				var w StateWrite
				if json.Unmarshal(ev.Data, &w) == nil {
					r.writes = append(r.writes, w)
				}
			}
		}
		if len(evs) < 500 {
			break
		}
	}
	return append([]StateWrite(nil), r.writes...)
}

// takePending removes and returns the writes not yet persisted.
func (s *State) takePending() []StateWrite {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ws := s.pending
	s.pending = nil
	return ws
}

// appendStateTx persists writes as middleware.state events inside the
// transaction that commits the work they belong to (a turn's decision, a
// tool call's result): a write lands exactly when that work commits — a
// discarded or redone turn, or a duplicate call attempt, records none.
func (e *Engine) appendStateTx(tx store.Tx, scope, taskID, runID string, ws []StateWrite) {
	for _, w := range ws {
		e.appendEventTx(tx, &schema.Event{Scope: scope, TaskID: taskID, RunID: runID, Type: schema.EventMiddlewareState, Data: eventData(w)})
	}
}

// callState holds a tool call's middleware state writes until its
// result commits (key: callID#attempt).
var callState sync.Map

func callStateKey(callID string, attempt int) string { return fmt.Sprintf("%s#%d", callID, attempt) }
