package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
)

type stateData struct {
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
}

var stateEntry = log.Register[stateData]("agent.state", func(d stateData) error {
	if d.Name == "" {
		return errors.New("state without a name")
	}
	if len(d.Value) == 0 || !json.Valid(d.Value) {
		return errors.New("state value is not JSON")
	}
	return nil
})

// State is a named typed value projected from the thread log. Names should
// be namespaced by the middleware or application that owns them.
type State[T any] struct{ name string }

// NewState declares a named state slot.
func NewState[T any](name string) *State[T] {
	if name == "" || strings.ContainsAny(name, "/#") {
		panic("agent: invalid state name")
	}
	return &State[T]{name: name}
}

// Name returns the log namespace of s.
func (s *State[T]) Name() string { return s.name }

// Entry encodes v as the state's log entry without committing it. Middleware
// use it when the write must commit atomically with a tool result.
func (s *State[T]) Entry(v T) (log.Entry, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return log.Entry{}, err
	}
	return stateEntry.New(stateData{Name: s.name, Value: raw})
}

// Set records v as the state's latest value. The state entry commits in the
// same all-or-nothing batch as its durable step record.
func (s *State[T]) Set(c durable.Ctx, v T) error {
	_, err := durable.StepEntries(c, "state", func(context.Context) (bool, []log.Entry, error) {
		e, err := s.Entry(v)
		if err != nil {
			return false, nil, err
		}
		return true, []log.Entry{e}, nil
	})
	return err
}

// Get returns the latest value on entries, which must already be reduced to
// the branch path (log.Path). The zero value and false mean no value exists.
func (s *State[T]) Get(entries []log.Entry) (T, bool, error) {
	var out T
	for i := len(entries) - 1; i >= 0; i-- {
		e := entries[i]
		if e.Type != stateEntry.Name() {
			continue
		}
		d, err := stateEntry.Decode(e)
		if err != nil {
			return out, false, err
		}
		if d.Name != s.name {
			continue
		}
		if err := json.Unmarshal(d.Value, &out); err != nil {
			return out, false, err
		}
		return out, true, nil
	}
	return out, false, nil
}
