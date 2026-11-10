package kernel

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/threads3/framework/kernel/checkpoint"
)

// ChannelDef is a state channel as the graph sees it. Channel[T] is the
// only implementation; the interface lets graphs mix value types.
type ChannelDef interface {
	Name() string
	// reduce folds an update into the current value (has = a value exists);
	// dc (may be nil) caches decoded values.
	reduce(dc *decodeCache, old json.RawMessage, has bool, upd json.RawMessage) (json.RawMessage, error)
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
	tail func(old, update T) (res, add T, ok bool)
}

// WithClone makes reads decode the channel once per value change and hand
// out clone(cached) (clone must leave nothing a reader could change in
// the cached value) — for large, often-read channels such as a message
// list.
func (c Channel[T]) WithClone(clone func(T) T) Channel[T] {
	c.clone = clone
	return c
}

// WithAppendTail lets a reduced JSON-array channel skip re-encoding its
// whole value when an update only appends: tail returns the fold's result,
// the appended elements and ok (false = fold as usual); it must not change
// old (the shared cached value). Needs WithClone.
func (c Channel[T]) WithAppendTail(tail func(old, update T) (res, add T, ok bool)) Channel[T] {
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
	raw, ok := s.values[c.name]
	if !ok {
		return v, false
	}
	if c.clone != nil {
		if x, hit := s.cache.get(c.name, raw); hit {
			return c.clone(x.(T)), true
		}
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, false
	}
	if c.clone != nil {
		s.cache.put(c.name, raw, v)
		return c.clone(v), true
	}
	return v, true
}

// Shared is Get without the copy for a WithClone channel: the value is
// shared with every other reader of the state, so the caller must only
// read it (for hot read-only scans; anything handed on to other code
// should come from Get).
func (c Channel[T]) Shared(s State) T {
	raw, ok := s.values[c.name]
	if !ok {
		var zero T
		return zero
	}
	if c.clone == nil {
		return c.Get(s)
	}
	v, err := c.cached(s.cache, raw)
	if err != nil {
		var zero T
		return zero
	}
	return v
}

// cached decodes raw through dc (shared value: callers must not change it).
func (c Channel[T]) cached(dc *decodeCache, raw json.RawMessage) (T, error) {
	if x, hit := dc.get(c.name, raw); hit {
		return x.(T), nil
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, err
	}
	dc.put(c.name, raw, v)
	return v, nil
}

// Set is a write of v to the channel (folded by the reducer, if any).
func (c Channel[T]) Set(v T) Write {
	raw, err := json.Marshal(v)
	return Write{Channel: c.name, Value: raw, err: err}
}

func (c Channel[T]) reduced() bool { return c.fold != nil }

func (c Channel[T]) reduce(dc *decodeCache, old json.RawMessage, has bool, upd json.RawMessage) (json.RawMessage, error) {
	if c.fold == nil {
		return upd, nil
	}
	if c.clone != nil && dc != nil {
		return c.reduceCached(dc, old, has, upd)
	}
	var o, u T
	if has {
		if err := json.Unmarshal(old, &o); err != nil {
			return nil, fmt.Errorf("channel %s: decode state: %w", c.name, err)
		}
	}
	if err := json.Unmarshal(upd, &u); err != nil {
		return nil, fmt.Errorf("channel %s: decode update: %w", c.name, err)
	}
	return json.Marshal(c.fold(o, u))
}

// reduceCached folds with the old value from the cache; an append-only
// update extends the old JSON array instead of re-encoding all of it.
func (c Channel[T]) reduceCached(dc *decodeCache, old json.RawMessage, has bool, upd json.RawMessage) (json.RawMessage, error) {
	var shared, u T
	if has {
		x, err := c.cached(dc, old)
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
	if c.tail != nil && has {
		if res, add, ok := c.tail(shared, u); ok {
			enc, err := json.Marshal(add)
			if err != nil {
				return nil, err
			}
			if raw, ok := appendJSONArray(old, enc); ok {
				dc.put(c.name, raw, res)
				return raw, nil
			}
		}
	}
	var o T
	if has {
		o = c.clone(shared)
	}
	res := c.fold(o, u)
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, err
	}
	dc.put(c.name, raw, res)
	return raw, nil
}

// appendJSONArray returns the array old followed by the elements of the
// array add (ok = both are arrays). old's bytes are copied, never changed.
func appendJSONArray(old, add json.RawMessage) (json.RawMessage, bool) {
	o, a := bytes.TrimSpace(old), bytes.TrimSpace(add)
	if len(o) < 2 || o[0] != '[' || o[len(o)-1] != ']' || len(a) < 2 || a[0] != '[' || a[len(a)-1] != ']' {
		return nil, false
	}
	if len(a) == 2 || len(bytes.TrimSpace(a[1:len(a)-1])) == 0 {
		return old, true
	}
	if len(bytes.TrimSpace(o[1:len(o)-1])) == 0 {
		return slices.Clone(a), true
	}
	out := make([]byte, 0, len(o)+len(a))
	out = append(out, o[:len(o)-1]...)
	out = append(out, ',')
	out = append(out, a[1:]...)
	return out, true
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
	values map[string]json.RawMessage
	cache  *decodeCache // decoded values of cloneable channels (may be nil)
}

// Raw returns a channel's JSON value.
func (s State) Raw(name string) (json.RawMessage, bool) {
	v, ok := s.values[name]
	return v, ok
}

// Values returns a copy of every set channel's JSON value.
func (s State) Values() map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(s.values))
	for k, v := range s.values {
		out[k] = v
	}
	return out
}

// With returns a copy of s with ws applied as plain replacements (no
// reducers) — for tests and routing helpers.
func (s State) With(ws ...Write) State {
	out := s.Values()
	for _, w := range ws {
		out[w.Channel] = w.Value
	}
	return State{values: out, cache: s.cache}
}
