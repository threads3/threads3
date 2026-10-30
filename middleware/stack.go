package middleware

import (
	"fmt"
	"slices"
	"strings"

	"github.com/threads3/framework/runtime"
)

// Stack assembles a middleware chain the way Deep Agents assembles its
// harness — a default stack the caller edits by name — but with explicit
// operations instead of implicit same-name replacement, and a checked
// order: entries sort by Phase (runtime.Placer; unplaced entries go last),
// then by their After/Before constraints, then by position in the stack.
// Build reports unknown targets, ambiguous names and cycles instead of
// guessing. The engine runs the built chain as given.
//
//	chain, err := middleware.NewStack(defaults...).
//		Replace("clear_tool_results", myEditor).
//		InsertAfter("tool_limit", audit).
//		Remove("tool_retry").
//		Build()
type Stack struct {
	entries []stackEntry
	err     error
}

type stackEntry struct {
	mw    runtime.Middleware
	place runtime.Placement
}

// NewStack starts a stack with mws, each placed by its own Placement.
func NewStack(mws ...runtime.Middleware) *Stack {
	return new(Stack).Add(mws...)
}

func placementOf(m runtime.Middleware) runtime.Placement {
	if p, ok := runtime.Unwrap(m).(runtime.Placer); ok {
		return p.Placement()
	}
	return runtime.Placement{}
}

// Add appends mws, each placed by its own Placement.
func (s *Stack) Add(mws ...runtime.Middleware) *Stack {
	for _, m := range mws {
		if m != nil {
			s.entries = append(s.entries, stackEntry{m, placementOf(m)})
		}
	}
	return s
}

// AddAt appends m with placement p (overriding m's own).
func (s *Stack) AddAt(p runtime.Placement, m runtime.Middleware) *Stack {
	if m != nil {
		s.entries = append(s.entries, stackEntry{m, p})
	}
	return s
}

// find returns the index of the single entry named name.
func (s *Stack) find(op, name string) int {
	at := -1
	for i, e := range s.entries {
		if e.mw.Name() != name {
			continue
		}
		if at >= 0 {
			s.fail(fmt.Errorf("middleware stack: %s %q: more than one middleware has that name", op, name))
			return -1
		}
		at = i
	}
	if at < 0 {
		s.fail(fmt.Errorf("middleware stack: %s %q: no middleware has that name", op, name))
	}
	return at
}

func (s *Stack) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

// Replace swaps the middleware named name for m in place. m keeps the
// replaced entry's placement unless it declares a phase of its own.
func (s *Stack) Replace(name string, m runtime.Middleware) *Stack {
	if i := s.find("replace", name); i >= 0 && m != nil {
		p := placementOf(m)
		if p.Phase == runtime.PhaseDefault {
			p = s.entries[i].place
		}
		s.entries[i] = stackEntry{m, p}
	}
	return s
}

// InsertAfter puts m right after the middleware named name, in its phase.
func (s *Stack) InsertAfter(name string, m runtime.Middleware) *Stack {
	return s.insert("insert after", name, m, 1)
}

// InsertBefore puts m right before the middleware named name, in its phase.
func (s *Stack) InsertBefore(name string, m runtime.Middleware) *Stack {
	return s.insert("insert before", name, m, 0)
}

func (s *Stack) insert(op, name string, m runtime.Middleware, off int) *Stack {
	i := s.find(op, name)
	if i < 0 || m == nil {
		return s
	}
	p := placementOf(m)
	p.Phase = s.entries[i].place.Phase
	if off == 1 {
		p.After = append(slices.Clone(p.After), name)
	} else {
		p.Before = append(slices.Clone(p.Before), name)
	}
	s.entries = slices.Insert(s.entries, i+off, stackEntry{m, p})
	return s
}

// Remove drops the middleware named name.
func (s *Stack) Remove(name string) *Stack {
	if i := s.find("remove", name); i >= 0 {
		s.entries = slices.Delete(s.entries, i, i+1)
	}
	return s
}

// Entries returns the middleware in stack (not built) order, unsorted.
func (s *Stack) Entries() []runtime.Middleware {
	out := make([]runtime.Middleware, len(s.entries))
	for i, e := range s.entries {
		out[i] = e.mw
	}
	return out
}

// Names lists the entries in stack (not built) order.
func (s *Stack) Names() []string {
	out := make([]string, len(s.entries))
	for i, e := range s.entries {
		out[i] = e.mw.Name()
	}
	return out
}

// Build returns the ordered chain. Constraints naming middleware absent
// from the stack are ignored (an optional neighbour may not be
// configured); an order no constraint set can satisfy is an error.
func (s *Stack) Build() ([]runtime.Middleware, error) {
	if s.err != nil {
		return nil, s.err
	}
	n := len(s.entries)
	rank := func(i int) int {
		if p := s.entries[i].place.Phase; p != runtime.PhaseDefault {
			return int(p)
		}
		return int(^uint(0) >> 1)
	}
	byName := map[string][]int{}
	for i, e := range s.entries {
		byName[e.mw.Name()] = append(byName[e.mw.Name()], i)
	}
	// edge[a][b]: a must come before b
	edge := make([][]bool, n)
	for i := range edge {
		edge[i] = make([]bool, n)
	}
	for i := range s.entries {
		for j := range s.entries {
			if rank(i) < rank(j) {
				edge[i][j] = true
			}
		}
		for _, a := range s.entries[i].place.After {
			for _, j := range byName[a] {
				if j != i {
					edge[j][i] = true
				}
			}
		}
		for _, b := range s.entries[i].place.Before {
			for _, j := range byName[b] {
				if j != i {
					edge[i][j] = true
				}
			}
		}
	}
	indeg := make([]int, n)
	for a := range edge {
		for b := range edge[a] {
			if edge[a][b] {
				indeg[b]++
			}
		}
	}
	done := make([]bool, n)
	out := make([]runtime.Middleware, 0, n)
	for len(out) < n {
		pick := -1
		for i := 0; i < n; i++ {
			if done[i] || indeg[i] > 0 {
				continue
			}
			if pick < 0 || rank(i) < rank(pick) {
				pick = i
			}
		}
		if pick < 0 {
			var stuck []string
			for i := 0; i < n; i++ {
				if !done[i] {
					stuck = append(stuck, s.entries[i].mw.Name())
				}
			}
			return nil, fmt.Errorf("middleware stack: the phase and after/before constraints of %s contradict each other", strings.Join(stuck, ", "))
		}
		done[pick] = true
		out = append(out, s.entries[pick].mw)
		for b := 0; b < n; b++ {
			if edge[pick][b] {
				indeg[b]--
			}
		}
	}
	return out, nil
}
