// Package kernel is a durable state-graph engine in the style of LangGraph:
// typed channels with reducers, nodes and (conditional) edges, Command and
// Send for dynamic routing and map-reduce, Pregel supersteps whose task
// outcomes are checkpointed as they finish (a crashed thread resumes
// without re-running finished tasks), Interrupt/Resume for human-in-the-
// loop, streaming, state history, time travel and UpdateState.
//
//	count := kernel.NewReducedChannel("count", kernel.Sum[int])
//	g := kernel.New(count).
//		AddNode("inc", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
//			return kernel.Update(count.Set(1)), nil
//		}).
//		AddEdge(kernel.START, "inc").AddEdge("inc", kernel.END)
//	r, err := g.Compile()
//	res, err := r.Invoke(ctx, kernel.Thread("t1"), kernel.Values(count.Set(41)))
package kernel

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/kvstore"
)

// START and END are the virtual entry and exit nodes.
const (
	START = "__start__"
	END   = "__end__"
)

// Node is a graph node: it reads the state and returns the writes and
// routing of its step (nil = no writes, follow the edges).
type Node func(ctx context.Context, s State) (*Command, error)

// Command is a node's output (LangGraph's Command): channel writes plus
// optional explicit routing. A non-empty Goto or Send replaces the node's
// outgoing edges.
type Command struct {
	Update []Write
	Goto   []string
	Send   []Send
	// ToParent (LangGraph's graph=Command.PARENT): inside a subgraph, the
	// command is the parent's — the subgraph ends after this step, and
	// the subgraph node returns Update (after the subgraph's own writes,
	// through the parent's channels) and Goto (sibling nodes of the
	// parent; none = the node's edges). The multi-agent handoff. Send is
	// not allowed; outside a subgraph it is a node error.
	ToParent bool
}

// GotoParent is a Command routing the parent graph to node with writes
// (a handoff from inside a subgraph).
func GotoParent(node string, ws ...Write) *Command {
	return &Command{Update: ws, Goto: []string{node}, ToParent: true}
}

// Send schedules node with a private view of the state: the current state
// plus Update (applied as replacements, visible to that task only) — the
// map step of a map-reduce. Several Sends to one node run in parallel.
type Send struct {
	Node   string
	Update []Write
}

// Update is a Command carrying only writes.
func Update(ws ...Write) *Command { return &Command{Update: ws} }

// Goto is a Command routing to node (END ends the branch) with writes.
func Goto(node string, ws ...Write) *Command { return &Command{Update: ws, Goto: []string{node}} }

// RetryPolicy retries a failing node (not an interrupted one). JSON
// workflows (package graph) carry their own retry/timeout/cache policies
// with engine semantics; see graph.RetryPolicy.
type RetryPolicy struct {
	// MaxAttempts counts the first try; < 2 disables retries.
	MaxAttempts int
	// InitialInterval before the second attempt (default 500 ms), times
	// BackoffFactor (default 2) per attempt, capped at MaxInterval
	// (default 30 s).
	InitialInterval time.Duration
	BackoffFactor   float64
	MaxInterval     time.Duration
	// RetryOn picks retryable errors (nil = every error).
	RetryOn func(error) bool
}

// NodeOption configures a node.
type NodeOption func(*nodeSpec)

// WithRetry sets a node's retry policy.
func WithRetry(p RetryPolicy) NodeOption { return func(n *nodeSpec) { n.retry = p } }

// WithDefer makes the node wait until no other task is pending anywhere in
// the graph (LangGraph's defer=True): a fan-in node reached by branches of
// different lengths runs once, after the last of them. A Send to it is a
// task of its own and waits the same way.
func WithDefer() NodeOption { return func(n *nodeSpec) { n.deferred = true } }

type nodeSpec struct {
	name  string
	fn    Node
	retry RetryPolicy
	sub   *subgraphSpec // AddSubgraph
	cache *CachePolicy
	// deferred: WithDefer
	deferred bool
}

type branch struct {
	route   func(State) string
	send    func(State) []Send
	targets []string
}

// Graph is a state graph under construction. Builder methods record the
// first error; Compile reports it.
type Graph struct {
	channels map[string]ChannelDef
	chOrder  []string
	nodes    map[string]*nodeSpec
	order    []string
	edges    map[string][]string
	branches map[string][]branch
	err      error
	// inputs / outputs: InputChannels / OutputChannels (nil = all)
	inputs, outputs map[string]bool
}

// InputChannels limits what the graph takes from its parent when it runs
// as a subgraph (LangGraph's input_schema): only these channels are
// copied in; the others start empty (private state).
func (g *Graph) InputChannels(chs ...ChannelDef) *Graph {
	g.inputs = g.boundary("input", chs)
	return g
}

// OutputChannels limits what the graph hands back to its parent when it
// runs as a subgraph (LangGraph's output_schema): writes to other
// channels stay inside, even when the parent declares a channel of the
// same name.
func (g *Graph) OutputChannels(chs ...ChannelDef) *Graph {
	g.outputs = g.boundary("output", chs)
	return g
}

func (g *Graph) boundary(what string, chs []ChannelDef) map[string]bool {
	set := map[string]bool{}
	for _, c := range chs {
		if g.channels[c.Name()] == nil {
			g.fail(fmt.Errorf("kernel: %s channel %q is not declared", what, c.Name()))
		}
		set[c.Name()] = true
	}
	return set
}

func (g *Graph) takes(ch string) bool { return g.inputs == nil || g.inputs[ch] }
func (g *Graph) gives(ch string) bool { return g.outputs == nil || g.outputs[ch] }

// New starts a graph over the given channels.
func New(channels ...ChannelDef) *Graph {
	g := &Graph{channels: map[string]ChannelDef{}, nodes: map[string]*nodeSpec{}, edges: map[string][]string{}, branches: map[string][]branch{}}
	for _, c := range channels {
		if c.Name() == "" || g.channels[c.Name()] != nil {
			g.fail(fmt.Errorf("kernel: channel %q is empty or declared twice", c.Name()))
			continue
		}
		g.channels[c.Name()] = c
		g.chOrder = append(g.chOrder, c.Name())
	}
	return g
}

func (g *Graph) fail(err error) {
	if g.err == nil {
		g.err = err
	}
}

// AddNode adds a node.
func (g *Graph) AddNode(name string, fn Node, opts ...NodeOption) *Graph {
	switch {
	case name == "" || strings.HasPrefix(name, "__"):
		g.fail(fmt.Errorf("kernel: invalid node name %q", name))
	case g.nodes[name] != nil:
		g.fail(fmt.Errorf("kernel: node %q added twice", name))
	case fn == nil:
		g.fail(fmt.Errorf("kernel: node %q has no function", name))
	default:
		n := &nodeSpec{name: name, fn: fn}
		for _, o := range opts {
			o(n)
		}
		g.nodes[name] = n
		g.order = append(g.order, name)
	}
	return g
}

// AddEdge runs to after from (START = at the beginning).
func (g *Graph) AddEdge(from, to string) *Graph {
	g.edges[from] = append(g.edges[from], to)
	return g
}

// AddConditionalEdges routes after from by route's result: a node name or
// END. targets, when given, are the only allowed results (checked at
// Compile for existence and at run time for membership).
func (g *Graph) AddConditionalEdges(from string, route func(State) string, targets ...string) *Graph {
	if route == nil {
		g.fail(fmt.Errorf("kernel: conditional edge from %q has no route", from))
		return g
	}
	g.branches[from] = append(g.branches[from], branch{route: route, targets: targets})
	return g
}

// AddSendEdges fans out after from: each Send becomes a parallel task.
// targets, when given, are the nodes a Send may address (checked at
// Compile for existence and at run time for membership; Topology draws
// them).
func (g *Graph) AddSendEdges(from string, send func(State) []Send, targets ...string) *Graph {
	if send == nil {
		g.fail(fmt.Errorf("kernel: send edge from %q has no function", from))
		return g
	}
	g.branches[from] = append(g.branches[from], branch{send: send, targets: targets})
	return g
}

// CompileOption configures a compiled graph.
type CompileOption func(*Runnable)

// WithCheckpointer persists threads (default: an in-process
// checkpoint.Memory, lost with the process).
func WithCheckpointer(s checkpoint.Saver) CompileOption { return func(r *Runnable) { r.saver = s } }

// WithInterruptBefore pauses a thread before any of nodes runs; resume
// with Invoke(..., nil) or Resume.
func WithInterruptBefore(nodes ...string) CompileOption {
	return func(r *Runnable) { r.before = setOf(nodes) }
}

// WithInterruptAfter pauses a thread after any of nodes ran.
func WithInterruptAfter(nodes ...string) CompileOption {
	return func(r *Runnable) { r.after = setOf(nodes) }
}

// WithMaxConcurrency bounds how many tasks of one superstep run at once
// (0 = all in parallel) — e.g. a model asking for 20 tool calls.
func WithMaxConcurrency(n int) CompileOption { return func(r *Runnable) { r.workers = n } }

// WithStore gives nodes a long-term store shared across threads
// (LangGraph's compile(store=...)): GetRuntime(ctx).Store.
func WithStore(s kvstore.Store) CompileOption { return func(r *Runnable) { r.store = s } }

// WithRecursionLimit bounds the supersteps of one Invoke (default 25).
func WithRecursionLimit(n int) CompileOption { return func(r *Runnable) { r.limit = n } }

func setOf(xs []string) map[string]bool {
	m := map[string]bool{}
	for _, x := range xs {
		m[x] = true
	}
	return m
}

// ErrInvalidGraph wraps graph validation failures.
var ErrInvalidGraph = errors.New("kernel: invalid graph")

// Compile validates the graph and returns a runnable.
func (g *Graph) Compile(opts ...CompileOption) (*Runnable, error) {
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
	r := &Runnable{g: g, limit: 25, dc: newDecodeCache()}
	for _, o := range opts {
		o(r)
	}
	for _, set := range []map[string]bool{r.before, r.after} {
		for n := range set {
			if g.nodes[n] == nil {
				return nil, fmt.Errorf("%w: interrupt on unknown node %q", ErrInvalidGraph, n)
			}
		}
	}
	if !r.durability.valid() {
		return nil, fmt.Errorf("%w: unknown durability %q", ErrInvalidGraph, r.durability)
	}
	if r.saver == nil {
		r.saver = checkpoint.NewMemory()
	}
	if r.limit <= 0 {
		r.limit = 25
	}
	if err := r.compileSubgraphs(); err != nil {
		return nil, err
	}
	return r, nil
}
