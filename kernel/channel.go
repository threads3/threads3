package kernel

import (
	"encoding/json"
	"fmt"
	"maps"

	"github.com/threads3/framework/kernel/checkpoint"
)

// ChannelDef is a state channel as the graph sees it. Channel[T] is the
// only implementation; the interface lets graphs mix value types.
type ChannelDef interface {
	Name() string
	// reduce folds an update into the current value (nil = none yet).
	reduce(old *val, upd json.RawMessage) (*val, error)
	// reduced reports whether several writes in one step are allowed.
	reduced() bool
}

// Channel is a typed, JSON-serialized slot of the graph state (LangGraph's
// state key). Without a reducer a write replaces the value and two writes
// in the same superstep are an error; with one, writes fold in task order.
type Channel[T any] struct {
	name string
	fold func(old, update T) T
	// clone (WithClone) copies a decoded value deeply enough that a reader
	// changing its copy cannot change the state; with it the channel's
	// decoded values are cached and shared.
	clone func(T) T
	// tail (WithAppendTail) reports when folding update only appends to a
	// JSON array value: res = old followed by add.
	tail func(old, update T, grow bool) (res, add T, ok bool)
}

// WithClone makes reads decode the channel once per value and hand out
// clone(cached) (clone must leave nothing a reader could change in the
// cached value) — for large, often-read channels such as a message list.
func (c Channel[T]) WithClone(clone func(T) T) Channel[T] {
	c.clone = clone
	return c
}

// WithAppendTail lets a reduced JSON-array channel skip re-encoding (and
// copying) its whole value when an update only appends: tail returns the
// fold's result, the appended elements and ok (false = fold as usual); it
// must not change old (the shared cached value). grow is true for the
// first fold from old only: res may then extend old's backing storage in
// place (append into a slice's spare capacity) — no other value was or
// will be built on it; otherwise res must not share it. The new value
// keeps only the appended elements and the value it extends. Needs
// WithClone.
func (c Channel[T]) WithAppendTail(tail func(old, update T, grow bool) (res, add T, ok bool)) Channel[T] {
	c.tail = tail
	return c
}

// NewChannel declares a last-value channel.
func NewChannel[T any](name string) Channel[T] { return Channel[T]{name: name} }

// NewReducedChannel declares a channel whose writes fold through reduce
// (LangGraph's Annotated[T, reducer]). reduce must be pure.
func NewReducedChannel[T any](name string, reduce func(old, update T) T) Channel[T] {
	return Channel[T]{name: name, fold: reduce}
}

// Append is the list reducer: updates are appended to the current list.
func Append[E any](old, update []E) []E { return append(append([]E(nil), old...), update...) }

// Number is any integer or float type, named ones included (type Cents int).
type Number interface {
	~int | ~int8 | ~int16 | ~int32 | ~int64 | ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~float32 | ~float64
}

// Sum is the numeric reducer: updates are added.
func Sum[N Number](old, update N) N { return old + update }

// Name is the channel's key in the state.
func (c Channel[T]) Name() string { return c.name }

// Get returns the channel's value in s (the zero value when unset).
func (c Channel[T]) Get(s State) T {
	v, _ := c.Lookup(s)
	return v
}

// Lookup returns the value and whether one is set and decodes.
func (c Channel[T]) Lookup(s State) (T, bool) {
	var v T
	sv, ok := s.values[c.name]
	if !ok {
		return v, false
	}
	if c.clone != nil {
		x, err := decodedAs[T](sv)
		if err != nil {
			return v, false
		}
		return c.clone(x), true
	}
	if err := json.Unmarshal(sv.bytes(), &v); err != nil {
		return v, false
	}
	return v, true
}

// Shared is Get without the copy for a WithClone channel: the value is
// shared with every other reader of the state, so the caller must only
// read it (for hot read-only scans; anything handed on to other code
// should come from Get).
func (c Channel[T]) Shared(s State) T {
	sv, ok := s.values[c.name]
	if !ok || c.clone == nil {
		return c.Get(s)
	}
	v, err := decodedAs[T](sv)
	if err != nil {
		var zero T
		return zero
	}
	return v
}

// Set is a write of v to the channel (folded by the reducer, if any).
func (c Channel[T]) Set(v T) Write {
	raw, err := json.Marshal(v)
	return Write{Channel: c.name, Value: raw, err: err}
}

func (c Channel[T]) reduced() bool { return c.fold != nil }

func (c Channel[T]) reduce(old *val, upd json.RawMessage) (*val, error) {
	if c.fold == nil {
		return leaf(upd), nil
	}
	if c.clone != nil {
		return c.reduceCached(old, upd)
	}
	var o, u T
	if old != nil {
		if err := json.Unmarshal(old.bytes(), &o); err != nil {
			return nil, fmt.Errorf("channel %s: decode state: %w", c.name, err)
		}
	}
	if err := json.Unmarshal(upd, &u); err != nil {
		return nil, fmt.Errorf("channel %s: decode update: %w", c.name, err)
	}
	raw, err := json.Marshal(c.fold(o, u))
	if err != nil {
		return nil, err
	}
	return leaf(raw), nil
}

// reduceCached folds with the old value's decoded form; an append-only
// update extends the old value by the new items instead of re-encoding
// all of it.
func (c Channel[T]) reduceCached(old *val, upd json.RawMessage) (*val, error) {
	var shared, u T
	if old != nil {
		x, err := decodedAs[T](old)
		if err != nil {
			return nil, fmt.Errorf("channel %s: decode state: %w", c.name, err)
		}
		shared = x
	}
	if err := json.Unmarshal(upd, &u); err != nil {
		return nil, fmt.Errorf("channel %s: decode update: %w", c.name, err)
	}
	// tail must not change old (it gets the shared cached value); a fold
	// may, so it gets a clone
	if c.tail != nil && old != nil && old.array() {
		if res, add, ok := c.tail(shared, u, old.grown.CompareAndSwap(false, true)); ok {
			enc, err := json.Marshal(add)
			if err != nil {
				return nil, err
			}
			if string(enc) == "null" || isArray(enc) && emptyArray(enc) {
				return old, nil
			}
			if isArray(enc) {
				nv := old.extend(enc)
				nv.dec.Store(&decoded{res})
				return nv, nil
			}
		}
	}
	var o T
	if old != nil {
		o = c.clone(shared)
	}
	res := c.fold(o, u)
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, err
	}
	nv := leaf(raw)
	nv.dec.Store(&decoded{res})
	return nv, nil
}

// Write is one update of a channel; build it with Channel.Set.
type Write struct {
	Channel string
	Value   json.RawMessage
	err     error
}

func toCk(ws []Write) ([]checkpoint.Write, error) {
	var out []checkpoint.Write
	for _, w := range ws {
		if w.err != nil {
			return nil, fmt.Errorf("channel %s: encode: %w", w.Channel, w.err)
		}
		out = append(out, checkpoint.Write{Channel: w.Channel, Value: w.Value})
	}
	return out, nil
}

func fromCk(ws []checkpoint.Write) []Write {
	var out []Write
	for _, w := range ws {
		out = append(out, Write{Channel: w.Channel, Value: w.Value})
	}
	return out
}

// State is an immutable snapshot of the graph's channels.
type State struct {
	values vals
}

// Raw returns a channel's JSON value.
func (s State) Raw(name string) (json.RawMessage, bool) {
	v, ok := s.values[name]
	if !ok {
		return nil, false
	}
	return v.bytes(), true
}

// Values returns every set channel's JSON value.
func (s State) Values() map[string]json.RawMessage { return s.values.raw() }

// With returns a copy of s with ws applied as plain replacements (no
// reducers) — for tests and routing helpers.
func (s State) With(ws ...Write) State {
	out := maps.Clone(s.values)
	if out == nil {
		out = vals{}
	}
	for _, w := range ws {
		out[w.Channel] = leaf(w.Value)
	}
	return State{values: out}
}
