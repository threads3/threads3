// Package flow compiles typed state graphs into durable executions. It is
// the optional LangGraph-style syntax layer above durable: every node task
// is memoized as a durable step, fan-out uses durable Go, and human waits
// use durable Await.
package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"strings"

	"github.com/threads3/threads3/durable"
)

// START and END are the virtual entry and exit nodes.
const (
	START = "__start__"
	END   = "__end__"
)

var (
	// ErrInvalidGraph reports an invalid graph definition.
	ErrInvalidGraph = errors.New("flow: invalid graph")
	// ErrRecursionLimit reports more supersteps than the compiled limit.
	ErrRecursionLimit = errors.New("flow: recursion limit exceeded")
	// ErrInvalidUpdate reports writes no channel reducer can fold.
	ErrInvalidUpdate = errors.New("flow: invalid update")
	// ErrInputConflict reports input that differs from the input recorded
	// on an existing durable thread.
	ErrInputConflict = errors.New("flow: input conflicts with recorded thread input")
)

// Write is one state-channel update.
type Write struct {
	Channel string          `json:"channel"`
	Value   json.RawMessage `json:"value"`
	err     error
}

// Field writes one field by channel name, including a zero value.
func Field(name string, v any) Write {
	raw, err := json.Marshal(v)
	return Write{Channel: name, Value: raw, err: err}
}

// Command is a command node's output: writes plus optional routing. A
// non-empty Goto or Send replaces the node's outgoing edges.
type Command struct {
	Update []Write  `json:"update,omitempty"`
	Goto   []string `json:"goto,omitempty"`
	Send   []Send   `json:"send,omitempty"`
}

// Send schedules node with a private overlay of the state.
type Send struct {
	Node   string  `json:"node"`
	Update []Write `json:"update,omitempty"`
}

// Update is a Command carrying only writes.
func Update(ws ...Write) *Command { return &Command{Update: ws} }

// Goto is a Command routing to node (END ends the branch) with writes.
func Goto(node string, ws ...Write) *Command { return &Command{Update: ws, Goto: []string{node}} }

// RetryPolicy retries a failing node before its error is memoized.
type RetryPolicy = durable.RetryPolicy

type nodeOptions struct{ retry RetryPolicy }

type nodeSpec[S any] struct {
	name string
	fn   func(context.Context, S) (*Command, error)
	opts nodeOptions
}

type branch[S any] struct {
	route   func(S) string
	send    func(S) []Send
	targets []string
}

// StateGraph is a typed state graph under construction. Exported fields
// of S are channels named by their json tags; reduce:"append", "sum" or
// "merge" installs the corresponding reducer.
type StateGraph[S any] struct {
	sc       *schema[S]
	nodes    map[string]*nodeSpec[S]
	order    []string
	edges    map[string][]string
	branches map[string][]branch[S]
	err      error
}

// NewStateGraph derives a graph's channels from S.
func NewStateGraph[S any]() *StateGraph[S] {
	sc, err := newSchema[S]()
	g := &StateGraph[S]{sc: sc, nodes: map[string]*nodeSpec[S]{}, edges: map[string][]string{}, branches: map[string][]branch[S]{}}
	if err != nil {
		g.fail(err)
	}
	return g
}

func (g *StateGraph[S]) fail(err error) {
	if g.err == nil {
		g.err = err
	}
}

// AddNode adds a node returning a partial state. Non-zero fields are its
// writes; use Field or a command node for zero values.
func (g *StateGraph[S]) AddNode(name string, fn func(ctx context.Context, s S) (S, error), opts ...NodeOption) *StateGraph[S] {
	return g.AddCommandNode(name, func(ctx context.Context, s S) (*Command, error) {
		upd, err := fn(ctx, s)
		if err != nil {
			return nil, err
		}
		return Update(g.sc.writes(upd)...), nil
	}, opts...)
}

// AddCommandNode adds a node returning explicit writes and routing.
func (g *StateGraph[S]) AddCommandNode(name string, fn func(ctx context.Context, s S) (*Command, error), opts ...NodeOption) *StateGraph[S] {
	switch {
	case name == "" || strings.HasPrefix(name, "__"):
		g.fail(fmt.Errorf("flow: invalid node name %q", name))
	case g.nodes[name] != nil:
		g.fail(fmt.Errorf("flow: node %q added twice", name))
	case fn == nil:
		g.fail(fmt.Errorf("flow: node %q has no function", name))
	default:
		n := &nodeSpec[S]{name: name, fn: fn}
		for _, opt := range opts {
			opt(&n.opts)
		}
		g.nodes[name] = n
		g.order = append(g.order, name)
	}
	return g
}

// NodeOption configures a node.
type NodeOption func(*nodeOptions)

// WithRetry retries a failing node before its error is memoized.
func WithRetry(p RetryPolicy) NodeOption {
	return func(n *nodeOptions) { n.retry = p }
}

// AddEdge runs to after from (START = at the beginning).
func (g *StateGraph[S]) AddEdge(from, to string) *StateGraph[S] {
	g.edges[from] = append(g.edges[from], to)
	return g
}

// AddConditionalEdges routes after from by route's result: a node name or
// END. targets, when given, are the only allowed results.
func (g *StateGraph[S]) AddConditionalEdges(from string, route func(S) string, targets ...string) *StateGraph[S] {
	if route == nil {
		g.fail(fmt.Errorf("flow: conditional edge from %q has no route", from))
		return g
	}
	g.branches[from] = append(g.branches[from], branch[S]{route: route, targets: targets})
	return g
}

// AddSendEdges fans out after from; each yielded overlay is private to
// its task. targets, when given, are the only allowed destination nodes.
func (g *StateGraph[S]) AddSendEdges(from string, send func(S) iter.Seq2[string, S], targets ...string) *StateGraph[S] {
	if send == nil {
		g.fail(fmt.Errorf("flow: send edge from %q has no function", from))
		return g
	}
	fn := func(s S) []Send {
		var out []Send
		for node, overlay := range send(s) {
			out = append(out, Send{Node: node, Update: g.sc.writes(overlay)})
		}
		return out
	}
	g.branches[from] = append(g.branches[from], branch[S]{send: fn, targets: targets})
	return g
}

// CompileOption configures a compiled graph.
type CompileOption func(*compileConfig)

type compileConfig struct {
	limit       int
	concurrency int
}

// WithRecursionLimit bounds the supersteps of one workflow execution
// (default 25).
func WithRecursionLimit(n int) CompileOption {
	return func(c *compileConfig) { c.limit = n }
}

// WithMaxConcurrency bounds the tasks of one superstep running at once.
func WithMaxConcurrency(n int) CompileOption {
	return func(c *compileConfig) { c.concurrency = n }
}

// Compile validates the graph and returns its durable runnable form.
func (g *StateGraph[S]) Compile(opts ...CompileOption) (*Runnable[S], error) {
	if g.err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidGraph, g.err)
	}
	known := func(n string) bool { return n == END || g.nodes[n] != nil }
	if len(g.edges[START]) == 0 && len(g.branches[START]) == 0 {
		return nil, fmt.Errorf("%w: no edge from START", ErrInvalidGraph)
	}
	for from, tos := range g.edges {
		if from != START && g.nodes[from] == nil {
			return nil, fmt.Errorf("%w: edge from unknown node %q", ErrInvalidGraph, from)
		}
		for _, to := range tos {
			if !known(to) {
				return nil, fmt.Errorf("%w: edge %s → unknown node %q", ErrInvalidGraph, from, to)
			}
		}
	}
	for from, bs := range g.branches {
		if from != START && g.nodes[from] == nil {
			return nil, fmt.Errorf("%w: conditional edge from unknown node %q", ErrInvalidGraph, from)
		}
		for _, b := range bs {
			for _, to := range b.targets {
				if !known(to) {
					return nil, fmt.Errorf("%w: conditional edge %s → unknown node %q", ErrInvalidGraph, from, to)
				}
			}
		}
	}
	cfg := compileConfig{limit: 25}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.limit <= 0 {
		cfg.limit = 25
	}
	return &Runnable[S]{g: g, limit: cfg.limit, concurrency: cfg.concurrency}, nil
}
