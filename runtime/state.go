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
// definition's chain uses no state), for typed keys:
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
		var after int64
		for {
			evs, err := e.store.ReadEvents(ctx, store.EventQuery{Scope: scope, RunID: id, AfterSeq: after, Limit: 500})
			if err != nil {
				break
			}
			for _, ev := range evs {
				after = ev.Seq
				if ev.Type == schema.EventMiddlewareState {
					var w StateWrite
					if json.Unmarshal(ev.Data, &w) == nil {
						st.apply(w)
					}
				}
			}
			if len(evs) < 500 {
				break
			}
		}
	}
	return st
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
