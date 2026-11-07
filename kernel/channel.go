package kernel

import (
	"encoding/json"
	"fmt"

	"github.com/threads3/framework/kernel/checkpoint"
)

// ChannelDef is a state channel as the graph sees it. Channel[T] is the
// only implementation; the interface lets graphs mix value types.
type ChannelDef interface {
	Name() string
	// reduce folds an update into the current value (has = a value exists).
	reduce(old json.RawMessage, has bool, upd json.RawMessage) (json.RawMessage, error)
	// reduced reports whether several writes in one step are allowed.
	reduced() bool
}

// Channel is a typed, JSON-serialized slot of the graph state (LangGraph's
// state key). Without a reducer a write replaces the value and two writes
// in the same superstep are an error; with one, writes fold in task order.
type Channel[T any] struct {
	name string
	fold func(old, update T) T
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
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, false
	}
	return v, true
}

// Set is a write of v to the channel (folded by the reducer, if any).
func (c Channel[T]) Set(v T) Write {
	raw, err := json.Marshal(v)
	return Write{Channel: c.name, Value: raw, err: err}
}

func (c Channel[T]) reduced() bool { return c.fold != nil }

func (c Channel[T]) reduce(old json.RawMessage, has bool, upd json.RawMessage) (json.RawMessage, error) {
	if c.fold == nil {
		return upd, nil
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
type State struct{ values map[string]json.RawMessage }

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
	return State{values: out}
}
