package agentkit

import (
	"github.com/threads3/framework/kernel"
)

// StateSchema is a typed custom state for an agent (Deep Agents' custom
// state schema): one channel per exported field of S (json name;
// `reduce:"append|sum|merge"` for reducers). Add it as middleware; hooks
// write with c.Write(schema.Set(partial)...), tools with
// ToolWrites(ctx, schema.Set(partial)...), and anyone reads with Get
// (a hook's c.State, a tool's ToolState, a Result's State). On the engine
// the fields carry over between a task's runs.
type StateSchema[S any] struct {
	sc *kernel.Schema[S]
}

// NewStateSchema derives the schema of S.
func NewStateSchema[S any]() (*StateSchema[S], error) {
	sc, err := kernel.NewSchema[S]()
	if err != nil {
		return nil, err
	}
	return &StateSchema[S]{sc: sc}, nil
}

// MustStateSchema is NewStateSchema that panics (package-level vars).
func MustStateSchema[S any]() *StateSchema[S] {
	s, err := NewStateSchema[S]()
	if err != nil {
		panic(err)
	}
	return s
}

func (*StateSchema[S]) Name() string                    { return "state_schema" }
func (s *StateSchema[S]) Channels() []kernel.ChannelDef { return s.sc.Channels() }

// Get reads the typed state (missing fields stay zero).
func (s *StateSchema[S]) Get(st kernel.State) S {
	v, _ := s.sc.Decode(st)
	return v
}

// Set turns the non-zero fields of partial into writes.
func (s *StateSchema[S]) Set(partial S) []kernel.Write { return s.sc.Writes(partial) }

var _ ChannelProvider = (*StateSchema[struct{}])(nil)
