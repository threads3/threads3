package agentkit

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// Phase orders middleware in a Stack (lower runs first / outermost).
// The values match the engine's governance phases.
type Phase int

const (
	PhaseDefault    Phase = 0 // unplaced: after every placed entry
	PhaseGuard      Phase = 10
	PhaseBudget     Phase = 20
	PhaseCapability Phase = 30
	PhaseContext    Phase = 40
	PhaseTool       Phase = 50
	PhaseShape      Phase = 60
	PhaseObserve    Phase = 70
)

// Placement is where a middleware goes in a Stack: its phase, and the
// names it must come after / before.
type Placement struct {
	Phase  Phase    `json:"phase,omitempty"`
	After  []string `json:"after,omitempty"`
	Before []string `json:"before,omitempty"`
}

// Placer is a middleware with a placement of its own.
type Placer interface{ Placement() Placement }

// FailMode is what a middleware's failure does: FailOpen notes the error
// and goes on without the middleware's effect, FailClosed fails the run.
// FailDefault is closed (an error from a hook is an error).
type FailMode int

const (
	FailDefault FailMode = iota
	FailOpen
	FailClosed
)

// FailModer is a middleware with an explicit fail mode.
type FailModer interface{ FailMode() FailMode }

// Unwrap returns the middleware a wrapper (Restrict, WithPlacement, ...)
// runs, all the way down.
func Unwrap(mw Middleware) Middleware {
	for {
		u, ok := mw.(interface{ Unwrap() Middleware })
		if !ok {
			return mw
		}
		mw = u.Unwrap()
	}
}

// PermissionsOf returns the permissions of a restricted middleware (nil =
// unrestricted).
func PermissionsOf(mw Middleware) []Permission {
	for {
		if r, ok := mw.(*restricted); ok {
			return r.Permissions()
		}
		u, ok := mw.(interface{ Unwrap() Middleware })
		if !ok {
			return nil
		}
		mw = u.Unwrap()
	}
}

// placementOf is mw's own placement (through wrappers).
func placementOf(mw Middleware) Placement {
	for m := mw; ; {
		if p, ok := m.(Placer); ok {
			return p.Placement()
		}
		u, ok := m.(interface{ Unwrap() Middleware })
		if !ok {
			return Placement{}
		}
		m = u.Unwrap()
	}
}

// failModeOf is mw's fail mode (through wrappers).
func failModeOf(mw Middleware) FailMode {
	for m := mw; ; {
		if f, ok := m.(FailModer); ok {
			return f.FailMode()
		}
		u, ok := m.(interface{ Unwrap() Middleware })
		if !ok {
			return FailDefault
		}
		m = u.Unwrap()
	}
}

// Stack assembles a middleware chain the way Deep Agents assembles its
// harness — a default stack the caller edits by name — with explicit
// operations and a checked order: entries sort by Phase (unplaced last),
// then by their After/Before constraints, then by position. Build reports
// unknown targets, ambiguous names and contradictions.
//
//	chain, err := agentkit.NewStack(defaults...).
//		Replace("clear_tool_results", mine).
//		InsertAfter("tool_limit", audit).
//		Remove("tool_retry").
//		Build()
type Stack struct {
	entries []stackEntry
	err     error
}

type stackEntry struct {
	mw    Middleware
	place Placement
}

// NewStack starts a stack with mws, each placed by its own Placement.
func NewStack(mws ...Middleware) *Stack { return new(Stack).Add(mws...) }

// Add appends mws, each placed by its own Placement.
func (s *Stack) Add(mws ...Middleware) *Stack {
	for _, m := range mws {
		if m != nil {
			s.entries = append(s.entries, stackEntry{m, placementOf(m)})
		}
	}
	return s
}

// AddAt appends m with placement p (overriding m's own).
func (s *Stack) AddAt(p Placement, m Middleware) *Stack {
	if m != nil {
		s.entries = append(s.entries, stackEntry{m, p})
	}
	return s
}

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

// Replace swaps the middleware named name for m in place; m keeps the
// replaced entry's placement unless it declares a phase of its own.
func (s *Stack) Replace(name string, m Middleware) *Stack {
	if i := s.find("replace", name); i >= 0 && m != nil {
		p := placementOf(m)
		if p.Phase == PhaseDefault {
			p = s.entries[i].place
		}
		s.entries[i] = stackEntry{m, p}
	}
	return s
}

// InsertAfter puts m right after the middleware named name, in its phase.
func (s *Stack) InsertAfter(name string, m Middleware) *Stack {
	return s.insert("insert after", name, m, 1)
}

// InsertBefore puts m right before the middleware named name, in its phase.
func (s *Stack) InsertBefore(name string, m Middleware) *Stack {
	return s.insert("insert before", name, m, 0)
}

func (s *Stack) insert(op, name string, m Middleware, off int) *Stack {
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

// Entries returns the middleware in stack (not built) order.
func (s *Stack) Entries() []Middleware {
	out := make([]Middleware, len(s.entries))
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
// from the stack are ignored; an order no constraint set can satisfy is
// an error.
func (s *Stack) Build() ([]Middleware, error) {
	if s.err != nil {
		return nil, s.err
	}
	n := len(s.entries)
	rank := func(i int) int {
		if p := s.entries[i].place.Phase; p != PhaseDefault {
			return int(p)
		}
		return int(^uint(0) >> 1)
	}
	byName := map[string][]int{}
	for i, e := range s.entries {
		byName[e.mw.Name()] = append(byName[e.mw.Name()], i)
	}
	edge := make([][]bool, n) // edge[a][b]: a before b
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
	out := make([]Middleware, 0, n)
	for len(out) < n {
		pick := -1
		for i := 0; i < n; i++ {
			if !done[i] && indeg[i] == 0 && (pick < 0 || rank(i) < rank(pick)) {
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

// ChainEntry describes one middleware of a chain (the engine records the
// chain of every run as a middleware.chain event).
type ChainEntry struct {
	Name  string   `json:"name"`
	Type  string   `json:"type"`
	Hooks []string `json:"hooks,omitempty"`
	Phase Phase    `json:"phase,omitempty"`
	Fail  string   `json:"fail,omitempty"` // open | closed (explicit modes only)
	Tools []string `json:"tools,omitempty"`
	// ConfigDigest hashes the value's JSON form when it has one (never the
	// config itself: it may hold secrets).
	ConfigDigest string       `json:"config_digest,omitempty"`
	Restricted   bool         `json:"restricted,omitempty"`
	Permissions  []Permission `json:"permissions,omitempty"`
}

// ChainInfo describes a chain; Digest identifies it.
type ChainInfo struct {
	Digest   string       `json:"digest"`
	Entries  []ChainEntry `json:"middleware"`
	Warnings []string     `json:"warnings,omitempty"`
}

// hookOrder is every hook name, in the order DescribeChain reports them.
var hookOrder = []string{hookBeforeAgent, hookBeforeModel, hookWrapModel, hookAfterModel, hookWrapTool, hookAfterAgent}

// HooksOf lists the hooks mw takes part in.
func HooksOf(mw Middleware) []string {
	var out []string
	for _, h := range hookOrder {
		var ok bool
		switch h {
		case hookBeforeAgent:
			ok = takes[BeforeAgentHook](mw, h)
		case hookBeforeModel:
			ok = takes[BeforeModelHook](mw, h)
		case hookWrapModel:
			ok = takes[WrapModelCallHook](mw, h)
		case hookAfterModel:
			ok = takes[AfterModelHook](mw, h)
		case hookWrapTool:
			ok = takes[WrapToolCallHook](mw, h)
		case hookAfterAgent:
			ok = takes[AfterAgentHook](mw, h)
		}
		if ok {
			out = append(out, h)
		}
	}
	return out
}

// DescribeChain returns the ChainInfo of mws.
func DescribeChain(mws []Middleware) ChainInfo {
	info := ChainInfo{Entries: make([]ChainEntry, 0, len(mws))}
	for _, m := range mws {
		u := Unwrap(m)
		ce := ChainEntry{Name: m.Name(), Type: fmt.Sprintf("%T", u), Hooks: HooksOf(m), Phase: placementOf(m).Phase}
		if ps := PermissionsOf(m); ps != nil {
			ce.Restricted, ce.Permissions = true, append([]Permission{}, ps...)
		}
		switch failModeOf(m) {
		case FailOpen:
			ce.Fail = "open"
		case FailClosed:
			ce.Fail = "closed"
		}
		if tp, ok := m.(ToolProvider); ok {
			for _, t := range tp.Tools() {
				ce.Tools = append(ce.Tools, t.Spec().Name)
			}
		}
		if raw, err := json.Marshal(u); err == nil && string(raw) != "{}" && string(raw) != "null" {
			sum := sha256.Sum256(raw)
			ce.ConfigDigest = hex.EncodeToString(sum[:8])
		}
		info.Entries = append(info.Entries, ce)
	}
	raw, _ := json.Marshal(info.Entries)
	sum := sha256.Sum256(raw)
	info.Digest = "sha256:" + hex.EncodeToString(sum[:])
	info.Warnings = LintChain(mws)
	return info
}

// LintChain warns about middleware that take part in no hook and add no
// tools, prompt or state (likely a mistyped hook signature) and about
// names used twice.
func LintChain(mws []Middleware) []string {
	var out []string
	seen := map[string]int{}
	for _, m := range mws {
		if seen[m.Name()]++; seen[m.Name()] == 2 {
			out = append(out, fmt.Sprintf("middleware %q: the name is used more than once in the chain", m.Name()))
		}
		tp, tools := m.(ToolProvider)
		tools = tools && len(tp.Tools()) > 0
		_, prompt := m.(PromptProvider)
		cp, channels := m.(ChannelProvider)
		channels = channels && len(cp.Channels()) > 0
		if len(HooksOf(m)) == 0 && !tools && !prompt && !channels {
			out = append(out, fmt.Sprintf("middleware %q (%T) takes part in no hook and adds no tools: check the hook method signatures", m.Name(), Unwrap(m)))
		}
	}
	return out
}
