// Package kernelgraph compiles a declarative workflow (graph.Graph, the
// JSON the platform canvas produces) into a durable kernel graph:
//
//	wf, err := kernelgraph.Compile(g, kernelgraph.Options{Funcs: funcs, Graphs: lookup})
//	res, err := wf.Run(ctx, "order-17", "input text")
//	if res.Interrupted() { res, err = wf.Resume(ctx, "order-17", kernelgraph.Answer(res, `"approved"`)) }
//
// Semantics follow the engine's graph executor: edges are evaluated in
// order (first match wins, none = END), state fields fold through their
// reducers, MaxVisits bounds loops, Retry/Timeout/OnError and graph
// Defaults apply per node, interrupt nodes pause the thread (the resume
// value is the node output), parallel branches / subgraphs / map items run
// as nested kernel threads on the same checkpointer (so they resume after
// a crash too), and their pauses surface on the parent. Model, tool and
// agent nodes need an Executor (the engine provides one); compute nodes
// run Options.Funcs. Node caching needs Options.Cache.
package kernelgraph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/tool"
)

// Executor runs the node kinds that need an engine (model, tool, agent).
type Executor interface {
	Execute(ctx context.Context, g graph.Graph, node string, n graph.Node, state map[string]json.RawMessage) (json.RawMessage, error)
}

// StepInfo identifies one node execution like the engine's step log:
// Key = [Branch "/"] Node "#" Iteration, with Branch "p:<node>:<i>" for a
// parallel branch, "s:<node>" for a subgraph, "m:<node>#<iter>:<i>" for a
// map item (nested branches joined by "/"; "" at the root).
type StepInfo struct {
	Branch    string
	Node      string
	Iteration int
	Key       string
}

// Hooks observe node executions (the engine records its step log, events
// and checkpoints here; register transactional writes with kernel.OnCommit
// from AfterNode so they commit with the node's outcome).
type Hooks struct {
	// BeforeNode runs before a node executes (after the visit check); an
	// error fails the run without OnError routing.
	BeforeNode func(ctx context.Context, s StepInfo, n graph.Node, state map[string]json.RawMessage) error
	// AfterNode runs once the node finished: out and the folded state on
	// success, err on failure; next is where the run goes (the first
	// matching edge, or the OnError target; "" = END, also for an
	// unrouted failure). Pauses (interrupts) do not reach it.
	AfterNode func(ctx context.Context, s StepInfo, n graph.Node, out json.RawMessage, state map[string]json.RawMessage, err error, next string) error
}

type branchKey struct{}
type stepInfoKey struct{}

// Step returns the running node's StepInfo (inside an Executor or hook).
func Step(ctx context.Context) (StepInfo, bool) {
	s, ok := ctx.Value(stepInfoKey{}).(StepInfo)
	return s, ok
}

func joinBranch(parent, child string) string {
	if parent == "" {
		return child
	}
	return parent + "/" + child
}

// Cache stores node outputs: graph.NodeCache, which runtime.NodeCache
// also is.
type Cache = graph.NodeCache

// CacheOf serves graph node outputs from a kernel node-result cache (one
// LRU and one remote-cache interface for both graph layers; a kernel
// cache error is a miss).
func CacheOf(c kernel.Cache) Cache { return kernelCache{c} }

type kernelCache struct{ c kernel.Cache }

func (k kernelCache) Get(ctx context.Context, key string) (json.RawMessage, bool) {
	v, ok, err := k.c.Get(ctx, key)
	return v, ok && err == nil
}

func (k kernelCache) Put(ctx context.Context, key string, val json.RawMessage, ttl time.Duration) {
	_ = k.c.Put(ctx, key, val, ttl)
}

// EffectReporter is implemented by Executors that know their tools'
// effects (Std does): only read-only tool nodes are cacheable.
type EffectReporter interface {
	ToolEffect(name string) (tool.Effect, bool)
}

// Options configures Compile.
type Options struct {
	// Funcs are the compute node functions.
	Funcs map[string]graph.Func
	// Graphs resolves parallel branch / subgraph / map child graphs.
	Graphs func(name string) (graph.Graph, bool)
	// Exec runs model, tool and agent nodes (nil: those nodes fail).
	Exec Executor
	// Checkpointer persists threads (default: in-process memory). Nested
	// threads use it too.
	Checkpointer checkpoint.Saver
	// Cache, when set, serves nodes with Node.Cache (model, compute and
	// read-only tool nodes) from earlier identical runs — the engine's key:
	// node configuration without routing/policy fields + the state values
	// the node reads (all state for compute). Tool nodes are cached only
	// when Exec reports them read-only (EffectReporter).
	Cache Cache
	// Hooks observe node executions (root and nested).
	Hooks Hooks
	// ExecLeaves hands every node kind but parallel / subgraph / map to
	// Exec as is (no retry, timeout or cache here: the host applies its own
	// node policy); composite nodes still run their children as nested
	// threads, whose nodes reach Exec and the Hooks the same way (the
	// engine driver).
	ExecLeaves bool
	// Validate, when set, checks the graph with graph.Validate against
	// this registry first (its Funcs default to Options.Funcs).
	Validate *graph.Registry
}

// Workflow is a compiled graph.
type Workflow struct {
	g    graph.Graph
	opt  Options
	r    *kernel.Runnable
	mu   sync.Mutex
	kids map[string]*Workflow
}

var (
	state  = kernel.NewChannel[map[string]json.RawMessage]("graph_state")
	visits = kernel.NewChannel[map[string]int]("graph_visits")
	// entry is the first node of a run started with RunAt ("" = Start)
	entry = kernel.NewChannel[string]("graph_entry")
)

// Compile turns g into a kernel workflow.
func Compile(g graph.Graph, opt Options) (*Workflow, error) {
	if opt.Checkpointer == nil {
		opt.Checkpointer = checkpoint.NewMemory()
	}
	if opt.Validate != nil {
		reg := *opt.Validate
		if reg.Funcs == nil {
			reg.Funcs = opt.Funcs
		}
		if err := graph.Validate(g, reg); err != nil {
			return nil, err
		}
	}
	if _, ok := g.Nodes[g.Start]; !ok {
		return nil, fmt.Errorf("kernelgraph: start node %q not defined", g.Start)
	}
	w := &Workflow{g: g, opt: opt, kids: map[string]*Workflow{}}
	targets := []string{kname(g.Start)}
	for name := range g.Nodes {
		if name != g.Start {
			targets = append(targets, kname(name))
		}
	}
	kg := kernel.New(state, visits, entry).AddConditionalEdges(kernel.START, func(s kernel.State) string {
		if e := entry.Get(s); e != "" {
			return kname(e)
		}
		return kname(g.Start)
	}, targets...)
	for name := range g.Nodes {
		kg.AddNode(kname(name), w.node(name))
	}
	r, err := kg.Compile(kernel.WithCheckpointer(opt.Checkpointer), kernel.WithRecursionLimit(10_000))
	if err != nil {
		return nil, err
	}
	w.r = r
	return w, nil
}

// Result is a workflow run's outcome.
type Result struct {
	State map[string]json.RawMessage
	// Output is state[Graph.Output]; Text renders it like the engine
	// (strings verbatim, other values as JSON).
	Output     json.RawMessage
	Text       string
	Interrupts []kernel.PendingInterrupt
}

// Interrupted reports whether the run waits for input.
func (r *Result) Interrupted() bool { return len(r.Interrupts) > 0 }

// Pause is the value of an interrupt node's pause (PendingInterrupt.Value).
type Pause struct {
	Node   string `json:"node"`
	Prompt string `json:"prompt,omitempty"`
	// Graph and Nested are set for a pause inside a nested graph.
	Graph  string                     `json:"graph,omitempty"`
	Nested map[string]json.RawMessage `json:"nested,omitempty"`
}

// Run starts thread with input (state["input"], a JSON string) plus the
// graph's InitState.
func (w *Workflow) Run(ctx context.Context, thread, input string) (*Result, error) {
	in, _ := json.Marshal(input)
	return w.invoke(ctx, thread, kernel.Values(state.Set(w.initial(in)), visits.Set(map[string]int{}), entry.Set("")))
}

// RunState starts thread from an explicit state (nested graphs, tests).
func (w *Workflow) RunState(ctx context.Context, thread string, st map[string]json.RawMessage) (*Result, error) {
	return w.invoke(ctx, thread, kernel.Values(state.Set(st), visits.Set(map[string]int{}), entry.Set("")))
}

// RunAt starts thread at node start with a given state and visit counts
// (resuming a run whose progress lives elsewhere, e.g. a forked one).
func (w *Workflow) RunAt(ctx context.Context, thread string, st map[string]json.RawMessage, start string, vs map[string]int) (*Result, error) {
	if _, ok := w.g.Nodes[start]; !ok {
		return nil, fmt.Errorf("kernelgraph: RunAt unknown node %q", start)
	}
	if vs == nil {
		vs = map[string]int{}
	}
	return w.invoke(ctx, thread, kernel.Values(state.Set(st), visits.Set(vs), entry.Set(start)))
}

// Resume answers pending interrupts by ID with raw JSON node outputs (for
// a single pause, Answer builds the map).
func (w *Workflow) Resume(ctx context.Context, thread string, answers map[string]json.RawMessage) (*Result, error) {
	m := map[string]any{}
	for k, v := range answers {
		m[k] = v
	}
	return w.invoke(ctx, thread, kernel.ResumeEach(m))
}

// Continue resumes thread after a crash.
func (w *Workflow) Continue(ctx context.Context, thread string) (*Result, error) {
	return w.invoke(ctx, thread, nil)
}

// Answer answers every pending interrupt of r with the same raw value.
func Answer(r *Result, value json.RawMessage) map[string]json.RawMessage {
	out := map[string]json.RawMessage{}
	for _, it := range r.Interrupts {
		var p Pause
		if json.Unmarshal(it.Value, &p) == nil && p.Nested != nil {
			out[it.ID] = nestedAnswer(p, value)
			continue
		}
		out[it.ID] = value
	}
	return out
}

func nestedAnswer(p Pause, value json.RawMessage) json.RawMessage {
	m := map[string]json.RawMessage{}
	for id, raw := range p.Nested {
		var inner Pause
		if json.Unmarshal(raw, &inner) == nil && inner.Nested != nil {
			m[id] = nestedAnswer(inner, value)
		} else {
			m[id] = value
		}
	}
	b, _ := json.Marshal(m)
	return b
}

// Runnable exposes the kernel graph (history, time travel).
func (w *Workflow) Runnable() *kernel.Runnable { return w.r }

func (w *Workflow) initial(input json.RawMessage) map[string]json.RawMessage {
	st := map[string]json.RawMessage{graph.ImplicitInputKey: input}
	for k, v := range w.g.InitState {
		st[k] = v
	}
	return st
}

func (w *Workflow) invoke(ctx context.Context, thread string, in *kernel.Input) (*Result, error) {
	res, err := w.r.Invoke(ctx, kernel.Thread(thread), in)
	if res == nil {
		return nil, err
	}
	st := state.Get(res.State)
	out := &Result{State: st, Output: st[w.g.Output], Interrupts: res.Interrupts}
	out.Text = render(out.Output)
	return out, err
}

func render(v json.RawMessage) string {
	var s string
	if json.Unmarshal(v, &s) == nil {
		return s
	}
	return string(v)
}

// NodeError is a node failure that was not routed by OnError.
type NodeError struct {
	Node string
	Code string // budget_exhausted | timeout | failed
	Err  error
}

func (e *NodeError) Error() string { return fmt.Sprintf("graph node %s: %v", e.Node, e.Err) }
func (e *NodeError) Unwrap() error { return e.Err }

// node is one graph node as a kernel node: run it, fold its output,
// route by its edges (or its OnError route).
func (w *Workflow) node(name string) kernel.Node {
	return func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
		n := w.g.Effective(name, w.g.Nodes[name])
		st := copyState(state.Get(s))
		vs := map[string]int{}
		for k, v := range visits.Get(s) {
			vs[k] = v
		}
		vs[name]++
		if max := max(n.MaxVisits, 1); vs[name] > max {
			return nil, &NodeError{Node: name, Code: "budget_exhausted", Err: fmt.Errorf("node %s exceeded max visits", name)}
		}
		branch, _ := ctx.Value(branchKey{}).(string)
		info := StepInfo{Branch: branch, Node: name, Iteration: vs[name], Key: joinBranch(branch, fmt.Sprintf("%s#%d", name, vs[name]))}
		ctx = context.WithValue(ctx, stepInfoKey{}, info)
		if h := w.opt.Hooks.BeforeNode; h != nil {
			if err := h(ctx, info, n, st); err != nil {
				return nil, err
			}
		}
		after := func(out json.RawMessage, err error, next string) error {
			if next == graph.END {
				next = ""
			}
			if h := w.opt.Hooks.AfterNode; h != nil {
				return h(ctx, info, n, out, st, err, next)
			}
			return nil
		}
		out, err := w.exec(ctx, name, n, st)
		if err == nil {
			// an output that does not fit its state field fails the run
			// (never routed by OnError), as in the engine
			if ferr := fold(w.g, n, st, out, w.opt.Graphs); ferr != nil {
				ferr = &NodeError{Node: name, Code: "failed", Err: ferr}
				return nil, errors.Join(ferr, after(nil, ferr, ""))
			}
		}
		if err != nil {
			if kernel.IsInterrupt(err) || ctx.Err() != nil {
				return nil, err
			}
			if n.OnError == nil {
				if herr := after(nil, err, ""); herr != nil {
					return nil, errors.Join(err, herr)
				}
				return nil, err
			}
			code, msg := "failed", err.Error()
			var ne *NodeError
			if errors.As(err, &ne) {
				code = ne.Code
				if ne.Err != nil {
					msg = ne.Err.Error()
				}
			}
			if n.OnError.Key != "" {
				st[n.OnError.Key], _ = json.Marshal(map[string]string{"node": name, "code": code, "message": msg})
			}
			if herr := after(nil, err, n.OnError.To); herr != nil {
				return nil, herr
			}
			return goTo(n.OnError.To, st, vs), nil
		}
		next := graph.END
		for _, e := range n.Next {
			if e.When == nil || e.When.Eval(st) {
				next = e.To
				break
			}
		}
		if herr := after(out, nil, next); herr != nil {
			return nil, herr
		}
		return goTo(next, st, vs), nil
	}
}

// kname is a graph node's kernel node name: graph names may use any
// spelling (the platform compiles internal "__…" nodes), kernel names may
// not start with "__".
func kname(node string) string { return "n:" + node }

func goTo(to string, st map[string]json.RawMessage, vs map[string]int) *kernel.Command {
	if to == graph.END || to == "" {
		to = kernel.END
	} else {
		to = kname(to)
	}
	return kernel.Goto(to, state.Set(st), visits.Set(vs))
}

// fold merges a node output into state (graph.Apply per field reducer;
// parallel = a list of {key: value} per branch, subgraph = a key map).
func fold(g graph.Graph, n graph.Node, st map[string]json.RawMessage, out json.RawMessage, _ func(string) (graph.Graph, bool)) error {
	if len(out) == 0 {
		return nil
	}
	switch n.Kind {
	case graph.KindParallel:
		var ms []map[string]json.RawMessage
		if err := json.Unmarshal(out, &ms); err != nil {
			return err
		}
		for _, m := range ms {
			for k, v := range m {
				if err := graph.Apply(st, g.State[k], k, v); err != nil {
					return err
				}
			}
		}
		return nil
	case graph.KindSubgraph:
		var m map[string]json.RawMessage
		if err := json.Unmarshal(out, &m); err != nil {
			return err
		}
		for k, v := range m {
			if err := graph.Apply(st, g.State[k], k, v); err != nil {
				return err
			}
		}
		return nil
	}
	if n.Out == "" {
		return nil
	}
	return graph.Apply(st, g.State[n.Out], n.Out, out)
}

// exec runs one node (leaf kinds with retry and timeout).
func (w *Workflow) exec(ctx context.Context, name string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	switch n.Kind {
	case graph.KindParallel:
		return w.parallel(ctx, name, n, st)
	case graph.KindSubgraph:
		return w.subgraph(ctx, name, n, st)
	case graph.KindMap:
		return w.mapItems(ctx, name, n, st)
	}
	if w.opt.ExecLeaves {
		if w.opt.Exec == nil {
			return nil, fmt.Errorf("kernelgraph: ExecLeaves without an Executor")
		}
		return w.opt.Exec.Execute(ctx, w.g, name, n, copyState(st))
	}
	switch n.Kind {
	case graph.KindInterrupt:
		prompt := n.Prompt
		if len(graph.TemplateKeys(prompt)) > 0 {
			if r, err := graph.RenderString(prompt, st); err == nil {
				prompt = r
			}
		}
		return kernel.Interrupt(ctx, Pause{Node: name, Prompt: prompt})
	}
	key, cacheable := w.cacheKey(n, st)
	if cacheable {
		if out, ok := w.opt.Cache.Get(ctx, key); ok {
			return out, nil
		}
	}
	attempts := n.Retry.Attempts()
	var last error
	for a := 1; a <= attempts; a++ {
		if a > 1 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(n.Retry.Delay(a)):
			}
		}
		out, err := w.leaf(ctx, name, n, st)
		if err == nil && cacheable {
			w.opt.Cache.Put(ctx, key, out, n.CacheTTL())
		}
		if err == nil || kernel.IsInterrupt(err) || ctx.Err() != nil {
			return out, err
		}
		last = err
	}
	return nil, last
}

func (w *Workflow) leaf(ctx context.Context, name string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	if d := n.TimeoutDuration(); d > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}
	type res struct {
		out json.RawMessage
		err error
	}
	done := make(chan res, 1)
	in := copyState(st) // copied up front: an abandoned (timed-out) func keeps its own map
	go func() {         // a func that ignores ctx still yields to the timeout
		var r res
		if n.Kind == graph.KindCompute {
			fn := w.opt.Funcs[n.Func]
			if fn == nil {
				done <- res{err: fmt.Errorf("unregistered compute func %q", n.Func)}
				return
			}
			r.out, r.err = fn(ctx, in)
		} else if w.opt.Exec == nil {
			r.err = fmt.Errorf("%s node %s needs an Executor", n.Kind, name)
		} else {
			r.out, r.err = w.opt.Exec.Execute(ctx, w.g, name, n, in)
		}
		done <- r
	}()
	select {
	case r := <-done:
		return r.out, r.err
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, &NodeError{Node: name, Code: "timeout", Err: fmt.Errorf("node %s timed out after %s", name, n.TimeoutDuration())}
		}
		return nil, ctx.Err()
	}
}

// cacheKey mirrors the engine's nodeCacheKey.
func (w *Workflow) cacheKey(n graph.Node, st map[string]json.RawMessage) (string, bool) {
	if w.opt.Cache == nil || !n.Kind.Cacheable() || n.CacheTTL() <= 0 {
		return "", false
	}
	var keys []string
	switch n.Kind {
	case graph.KindModel:
		keys = graph.TemplateKeys(n.Prompt)
	case graph.KindTool:
		er, ok := w.opt.Exec.(EffectReporter)
		if !ok {
			return "", false
		}
		if eff, ok := er.ToolEffect(n.Tool); !ok || eff != tool.EffectReadOnly {
			return "", false
		}
		keys = graph.TemplateKeysJSON(n.Input)
	case graph.KindCompute:
		for k := range st {
			keys = append(keys, k)
		}
	}
	vals := map[string]json.RawMessage{}
	for _, k := range keys {
		root, _, _ := strings.Cut(k, ".")
		vals[root] = st[root]
	}
	cfg := n
	cfg.Next, cfg.MaxVisits, cfg.Retry, cfg.Timeout, cfg.OnError, cfg.Cache = nil, 0, nil, "", nil, nil
	names := slices.Sorted(maps.Keys(vals))
	b, _ := json.Marshal(struct {
		Model string
		Node  graph.Node
		Keys  []string
		Vals  map[string]json.RawMessage
	}{n.Model, cfg, names, vals})
	sum := sha256.Sum256(b)
	return "node:" + hex.EncodeToString(sum[:]), true
}

// --- nested graphs ---------------------------------------------------------

func (w *Workflow) child(name string) (*Workflow, error) {
	if w.opt.Graphs == nil {
		return nil, fmt.Errorf("graph %q: no Options.Graphs", name)
	}
	g, ok := w.opt.Graphs(name)
	if !ok {
		return nil, fmt.Errorf("unknown graph %q", name)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if k := w.kids[name]; k != nil {
		return k, nil
	}
	opt := w.opt
	opt.Validate = nil
	k, err := Compile(g, opt)
	if err != nil {
		return nil, err
	}
	w.kids[name] = k
	return k, nil
}

// nested is one child thread of a composite node.
type nested struct {
	wf     *Workflow
	name   string
	branch string // engine step-key branch of the child
	thread string
	start  map[string]json.RawMessage
	res    *Result
	err    error
}

// drive runs (or continues) the child thread to its end or a pause.
func (c *nested) drive(ctx context.Context) {
	ctx = context.WithValue(ctx, branchKey{}, c.branch)
	snap, err := c.wf.r.GetState(ctx, kernel.Thread(c.thread))
	switch {
	case errors.Is(err, kernel.ErrNoThread):
		c.res, c.err = c.wf.RunState(ctx, c.thread, c.start)
	case err != nil:
		c.err = err
	case len(snap.Next) > 0 && len(snap.Interrupts) == 0:
		c.res, c.err = c.wf.Continue(ctx, c.thread)
	default:
		st := state.Get(snap.State)
		c.res = &Result{State: st, Output: st[c.wf.g.Output], Interrupts: snap.Interrupts}
	}
}

// runNested drives the children (at most conc at once, in order when 1),
// then resolves their pauses one by one in child order through this
// node's own Interrupt calls (deterministic, so a replay matches answers
// by position and skips the ones already forwarded).
func runNested(ctx context.Context, kids []*nested, conc int) error {
	if conc <= 1 {
		for _, k := range kids {
			k.drive(ctx)
			if k.err != nil {
				return k.err
			}
		}
	} else {
		sem := make(chan struct{}, conc)
		var wg sync.WaitGroup
		var failed atomic.Bool
		for _, k := range kids {
			wg.Go(func() {
				sem <- struct{}{}
				defer func() { <-sem }()
				if failed.Load() || ctx.Err() != nil {
					return // an earlier child failed: start no more
				}
				if k.drive(ctx); k.err != nil {
					failed.Store(true)
				}
			})
		}
		wg.Wait()
	}
	for _, k := range kids {
		if k.err != nil {
			return k.err
		}
	}
	for _, k := range kids {
		for k.res != nil && k.res.Interrupted() {
			pending := map[string]json.RawMessage{}
			for _, it := range k.res.Interrupts {
				pending[it.ID] = it.Value
			}
			answers, err := kernel.InterruptAs[map[string]json.RawMessage](ctx, Pause{Graph: k.name, Nested: pending})
			if err != nil {
				return err
			}
			fwd := map[string]json.RawMessage{}
			for id, v := range answers {
				if _, ok := pending[id]; ok {
					fwd[id] = v
				}
			}
			if len(fwd) == 0 {
				continue // an answer replayed from an earlier pause
			}
			if k.res, k.err = k.wf.Resume(context.WithValue(ctx, branchKey{}, k.branch), k.thread, fwd); k.err != nil {
				return k.err
			}
		}
	}
	return nil
}

// childBranch is the engine branch of a child of the running node.
func (w *Workflow) childBranch(ctx context.Context, child string) string {
	si, _ := Step(ctx)
	return joinBranch(si.Branch, child)
}

func (w *Workflow) parent(ctx context.Context) string {
	info, _ := kernel.Info(ctx)
	return info.ThreadID + "/" + info.TaskID
}

func (w *Workflow) parallel(ctx context.Context, name string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	var kids []*nested
	for i, b := range n.Branches {
		wf, err := w.child(b)
		if err != nil {
			return nil, err
		}
		kids = append(kids, &nested{wf: wf, name: b, branch: w.childBranch(ctx, fmt.Sprintf("p:%s:%d", name, i)),
			thread: fmt.Sprintf("%s/p:%s:%d", w.parent(ctx), name, i), start: copyState(st)})
	}
	if err := runNested(ctx, kids, graph.MaxMapConcurrency); err != nil {
		return nil, err
	}
	var folds []map[string]json.RawMessage
	for _, k := range kids {
		if v, ok := k.res.State[k.wf.g.Output]; ok {
			folds = append(folds, map[string]json.RawMessage{k.wf.g.Output: v})
		}
	}
	return json.Marshal(folds)
}

func (w *Workflow) subgraph(ctx context.Context, name string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	wf, err := w.child(n.Graph)
	if err != nil {
		return nil, err
	}
	start := map[string]json.RawMessage{}
	for pk, ck := range n.InMap {
		if v, ok := graph.Get(st, pk); ok {
			start[ck] = v
		}
	}
	k := &nested{wf: wf, name: n.Graph, branch: w.childBranch(ctx, "s:"+name), thread: w.parent(ctx) + "/s:" + name, start: start}
	if err := runNested(ctx, []*nested{k}, 1); err != nil {
		return nil, err
	}
	folds := map[string]json.RawMessage{}
	for ck, pk := range n.OutMap {
		if v, ok := k.res.State[ck]; ok {
			folds[pk] = v
		}
	}
	return json.Marshal(folds)
}

func (w *Workflow) mapItems(ctx context.Context, name string, n graph.Node, st map[string]json.RawMessage) (json.RawMessage, error) {
	bad := func(e *MapError) error {
		e.Node, e.Items = name, n.Items
		return &NodeError{Node: name, Code: "invalid_input", Err: e}
	}
	raw, ok := graph.Get(st, n.Items)
	if !ok {
		return nil, bad(&MapError{Kind: MapMissing})
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, bad(&MapError{Kind: MapNotArray})
	}
	limit := n.MaxItems
	if limit <= 0 {
		limit = graph.DefaultMapMaxItems
	}
	if len(items) > limit {
		return nil, bad(&MapError{Kind: MapTooMany, Count: len(items), Limit: limit})
	}
	wf, err := w.child(n.Graph)
	if err != nil {
		return nil, err
	}
	var kids []*nested
	for i, it := range items {
		cs := copyState(st)
		cs[n.ItemKeyOrDefault()] = it
		if n.IndexKey != "" {
			cs[n.IndexKey], _ = json.Marshal(i)
		}
		iter := 1
		if si, ok := Step(ctx); ok {
			iter = si.Iteration
		}
		kids = append(kids, &nested{wf: wf, name: n.Graph, branch: w.childBranch(ctx, fmt.Sprintf("m:%s#%d:%d", name, iter, i)),
			thread: fmt.Sprintf("%s/m:%s:%d", w.parent(ctx), name, i), start: cs})
	}
	if err := runNested(ctx, kids, max(n.Concurrency, 1)); err != nil {
		for i, k := range kids {
			if k.err == nil || kernel.IsInterrupt(k.err) || ctx.Err() != nil {
				continue
			}
			code, msg := "failed", k.err.Error()
			var ne *NodeError
			if errors.As(k.err, &ne) {
				code = ne.Code
				if ne.Err != nil {
					msg = ne.Err.Error()
				}
			}
			return nil, &NodeError{Node: name, Code: code, Err: &MapError{Kind: MapItem, Node: name, Items: n.Items, Index: i, Message: msg, Err: k.err}}
		}
		return nil, err
	}
	outs := make([]json.RawMessage, len(kids))
	for i, k := range kids {
		outs[i] = json.RawMessage("null")
		if v, ok := k.res.State[wf.g.Output]; ok {
			outs[i] = v
		}
	}
	return json.Marshal(outs)
}

func copyState(in map[string]json.RawMessage) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// Map failure kinds (MapError.Kind).
const (
	MapMissing  = "missing"   // the items state value is absent
	MapNotArray = "not_array" // it is not a JSON array
	MapTooMany  = "too_many"  // more items than MaxItems
	MapItem     = "item"      // one item's child graph failed
)

// MapError describes a map node failure (hosts render their own wording).
type MapError struct {
	Kind         string
	Node, Items  string
	Count, Limit int
	// Index (0-based) and Message of the failing item, Err its error.
	Index   int
	Message string
	Err     error
}

func (e *MapError) Error() string {
	switch e.Kind {
	case MapMissing:
		return fmt.Sprintf("map %s: state %q has no value", e.Node, e.Items)
	case MapNotArray:
		return fmt.Sprintf("map %s: state %q is not an array", e.Node, e.Items)
	case MapTooMany:
		return fmt.Sprintf("map %s: %d items exceed the limit %d", e.Node, e.Count, e.Limit)
	}
	return fmt.Sprintf("map %s: item %d failed: %s", e.Node, e.Index+1, e.Message)
}

func (e *MapError) Unwrap() error { return e.Err }
