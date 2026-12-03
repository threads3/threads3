// Package agentkit builds tool-calling agents on the kernel (LangChain's
// create_agent): a model node and one durable task per tool call, with
// middleware hooks compiled into graph nodes and wrappers.
//
//	a, err := agentkit.New(m,
//		agentkit.WithSystemPrompt("You are helpful."),
//		agentkit.WithTools(weather),
//		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_email": {}})))
//	res, err := a.Invoke(ctx, "thread-1", agentkit.Prompt("What's the weather in Oslo?"))
//	fmt.Println(res.Text())
//
// Every tool call is its own kernel task: a crash or an approval pause
// never re-runs a call that already finished.
package agentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/tool"
)

// StructuredResponse holds the validated structured answer (WithOutput).
var StructuredResponse = kernel.NewChannel[json.RawMessage]("structured_response")

// toolCallArg is the private overlay of one tool task.
var toolCallArg = kernel.NewChannel[ToolUse]("tool_call")

// Option configures New.
type Option func(*config) error

type config struct {
	history   int // checkpoints kept per thread (0 = all)
	name      string
	system    string
	tools     []tool.Tool
	mws       []Middleware
	saver     checkpoint.Saver
	workdir   string
	sandbox   *sandbox.Spec
	limit     int
	parallel  int
	multitask kernel.MultitaskStrategy
	durable   kernel.Durability
	modelLog  ModelLog
	// sessionLog records model-visible request state (WithSessionLog)
	sessionLog *SessionLog
	// sessions holds the threads instead of kernel checkpoints (WithSessionStore)
	sessions session.Store
	store    kvstore.Store
	settings ModelSettings
	steer    SteerQueue
	commit   func(context.Context, Commit)
	after    func(context.Context, Commit)
	// commitObserver receives the session loop's commits after they are
	// durable (WithCommitObserver)
	commitObserver func(context.Context, Commit) error
	// noEffectGuard: the host keeps exactly-once dispatch itself
	noEffectGuard bool
	batch         func([]ToolUse) int
	models        func(string) (model.Model, bool)
	observer      func(context.Context, any)
	wrapTool      func(tool.Tool) tool.Tool
	output        *outputSpec
	channels      []kernel.ChannelDef
}

type outputSpec struct {
	tool   string
	schema json.RawMessage
}

// WithName names the agent (tool calls see it as Call.Agent).
func WithName(name string) Option { return func(c *config) error { c.name = name; return nil } }

// WithSystemPrompt sets the base system prompt.
func WithSystemPrompt(p string) Option { return func(c *config) error { c.system = p; return nil } }

// WithTools adds tools.
func WithTools(ts ...tool.Tool) Option {
	return func(c *config) error { c.tools = append(c.tools, ts...); return nil }
}

// WithMiddleware appends middleware (order matters: see Middleware).
func WithMiddleware(ms ...Middleware) Option {
	return func(c *config) error { c.mws = append(c.mws, ms...); return nil }
}

// WithCheckpointer persists threads (default: in-process memory).
//
// Deprecated: conversational threads converge on the session log —
// WithSessionStore for anything durable, the default for throwaway runs.
// Kernel checkpoints remain the persistence of kernel state graphs and
// workflows; only their use for agent threads is deprecated. See
// docs/migration.md for what changes (time travel becomes session.Fork,
// the inspect debugger reads checkpoints only). Removal is not scheduled;
// migration feedback is welcome.
func WithCheckpointer(s checkpoint.Saver) Option {
	return func(c *config) error { c.saver = s; return nil }
}

// WithWorkdir is the working directory tools run in (coding tools).
func WithWorkdir(dir string) Option { return func(c *config) error { c.workdir = dir; return nil } }

// WithSandbox runs exec tools in this sandbox.
func WithSandbox(s sandbox.Spec) Option { return func(c *config) error { c.sandbox = &s; return nil } }

// WithMaxSteps bounds the graph steps of one Invoke (default 200).
func WithMaxSteps(n int) Option { return func(c *config) error { c.limit = n; return nil } }

// WithHistoryLimit keeps at most about n checkpoints per thread: after
// each Invoke / Stream older ones are pruned (kernel Runnable.Prune; the
// checkpointer must implement checkpoint.Pruner, else nothing is pruned).
// Time travel reaches back that far; 0 = keep everything (default).
//
// Session-mode threads ignore this: the log is append-only and has no
// per-entry pruning yet (hosts expire whole sessions operationally,
// e.g. the engine's SessionMaxAge sweep). It retires together with the
// checkpoint persistence of agent threads — if you need bounded
// in-thread history on the session log, say so: the use case shapes
// the design.
func WithHistoryLimit(n int) Option { return func(c *config) error { c.history = n; return nil } }

// WithMaxParallelTools bounds how many tool calls of one model turn run at
// once (default: all in parallel).
func WithMaxParallelTools(n int) Option { return func(c *config) error { c.parallel = n; return nil } }

// WithMultitask sets what an Invoke on a thread that is already running
// does — wait (kernel.MultitaskEnqueue, default) or fail with
// kernel.ErrThreadBusy (kernel.MultitaskReject). With a store-backed
// checkpointer (storesaver) this holds across processes.
func WithMultitask(s kernel.MultitaskStrategy) Option {
	return func(c *config) error { c.multitask = s; return nil }
}

// WithDurability sets when the agent's steps reach the checkpointer
// (kernel.DurabilitySync default, Async, Exit). Steps whose projection
// commits with the host's transaction (WithCommit) are always stored at
// once.
func WithDurability(d kernel.Durability) Option {
	return func(c *config) error { c.durable = d; return nil }
}

// WithChannels declares extra state channels (custom state schema).
func WithChannels(chs ...kernel.ChannelDef) Option {
	return func(c *config) error { c.channels = append(c.channels, chs...); return nil }
}

// WithResponseSchema asks for a structured answer matching a JSON schema:
// the model gets a `respond` tool whose input is the answer.
func WithResponseSchema(schemaJSON json.RawMessage) Option {
	return func(c *config) error {
		if !json.Valid(schemaJSON) {
			return errors.New("agentkit: response schema is not valid JSON")
		}
		c.output = &outputSpec{tool: "respond", schema: schemaJSON}
		return nil
	}
}

// WithOutput asks for a structured answer of type T (schema derived from
// T's json/desc/enum tags); read it with Output[T].
func WithOutput[T any]() Option {
	return WithResponseSchema(tool.SchemaOf(reflect.New(reflect.TypeFor[T]()).Elem().Interface()))
}

// Agent is a compiled agent. It is safe for concurrent use: build one per
// configuration and share it; invocations of different threads run in
// parallel, invocations of the same thread one at a time (WithMultitask).
type Agent struct {
	cfg       config
	model     model.Model
	tools     []tool.Tool
	byName    map[string]tool.Tool
	r         *kernel.Runnable
	wrapModel []WrapModelCallHook
	wrapTool  []WrapToolCallHook
	prompts   []func(context.Context, kernel.State, *Runtime) string
	loopEntry string
	exit      string
	// session mode (WithSessionStore)
	topo     *topology
	channels []kernel.ChannelDef
	slocks   threadLocks
}

// New compiles an agent around m.
func New(m model.Model, opts ...Option) (*Agent, error) {
	if m == nil {
		return nil, errors.New("agentkit: nil model")
	}
	a := &Agent{model: m, byName: map[string]tool.Tool{}}
	a.cfg.limit = 200
	for _, o := range opts {
		if err := o(&a.cfg); err != nil {
			return nil, err
		}
	}
	if a.cfg.name == "" {
		a.cfg.name = "agent"
	}
	if a.cfg.sessions == nil && a.cfg.saver == nil && a.cfg.commit == nil && os.Getenv("THREADS3_AGENTKIT_SESSION") == "1" {
		// test switch: run agents without a checkpointer on the session
		// loop (the agentkit suite runs in both modes)
		a.cfg.sessions = session.NewMemory()
	}
	if a.cfg.sessions != nil {
		switch {
		case a.cfg.saver != nil:
			return nil, errors.New("agentkit: WithSessionStore and WithCheckpointer are exclusive")
		case a.cfg.commit != nil:
			return nil, errors.New("agentkit: WithCommit needs a transactional checkpointer, not WithSessionStore")
		case a.cfg.sessionLog != nil && a.cfg.sessionLog.Store == a.cfg.sessions:
			return nil, errors.New("agentkit: WithSessionLog cannot share the WithSessionStore store")
		}
	}
	addTool := func(t tool.Tool) error {
		name := t.Spec().Name
		if a.byName[name] != nil {
			return fmt.Errorf("agentkit: tool %q registered twice", name)
		}
		a.byName[name] = t
		a.tools = append(a.tools, t)
		return nil
	}
	for _, t := range a.cfg.tools {
		if err := addTool(t); err != nil {
			return nil, err
		}
	}
	if a.cfg.steer != nil {
		a.cfg.mws = append([]Middleware{steering{a.cfg.steer}}, a.cfg.mws...)
	}
	if a.cfg.output != nil {
		// first: its after_model hook runs last, on the final reply
		a.cfg.mws = append([]Middleware{structuredOutput{a}}, a.cfg.mws...)
	}
	channels := []kernel.ChannelDef{Messages, StructuredResponse, toolCallArg}
	channels = append(channels, a.cfg.channels...)
	seen := map[string]bool{}
	for _, mw := range a.cfg.mws {
		if mw == nil || mw.Name() == "" || seen[mw.Name()] {
			return nil, fmt.Errorf("agentkit: middleware %v is unnamed or added twice", mw)
		}
		seen[mw.Name()] = true
		took := false
		if tp, ok := mw.(ToolProvider); ok {
			took = true
			for _, t := range tp.Tools() {
				if a.cfg.wrapTool != nil {
					t = a.cfg.wrapTool(t)
				}
				if err := addTool(t); err != nil {
					return nil, err
				}
			}
		}
		if cp, ok := mw.(ChannelProvider); ok {
			took = true
			// middleware may share a channel (one state, several hooks):
			// declared once
			for _, ch := range cp.Channels() {
				if !slices.ContainsFunc(channels, func(c kernel.ChannelDef) bool { return c.Name() == ch.Name() }) {
					channels = append(channels, ch)
				}
			}
		}
		if w, ok := mw.(WrapModelCallHook); ok && takes[WrapModelCallHook](mw, hookWrapModel) {
			took = true
			a.wrapModel = append(a.wrapModel, protectedModel{mw: mw, w: w})
		}
		if w, ok := mw.(WrapToolCallHook); ok && takes[WrapToolCallHook](mw, hookWrapTool) {
			took = true
			a.wrapTool = append(a.wrapTool, protectedTool{mw: mw, w: w})
		}
		if p := promptOf(mw); p != nil {
			took = true
			a.prompts = append(a.prompts, p)
		}
		for _, hook := range []bool{takes[BeforeAgentHook](mw, hookBeforeAgent), takes[BeforeModelHook](mw, hookBeforeModel),
			takes[AfterModelHook](mw, hookAfterModel), takes[AfterAgentHook](mw, hookAfterAgent)} {
			took = took || hook
		}
		if !took {
			return nil, fmt.Errorf("agentkit: middleware %q implements no hook (check the method signatures)", mw.Name())
		}
	}
	if a.cfg.output != nil {
		if err := addTool(a.respondTool()); err != nil {
			return nil, err
		}
	}
	a.channels = channels
	g := a.build(kernel.New(channels...))
	copts := []kernel.CompileOption{kernel.WithRecursionLimit(a.cfg.limit), kernel.WithMaxConcurrency(a.cfg.parallel),
		kernel.WithMultitask(a.cfg.multitask), kernel.WithDurability(a.cfg.durable)}
	if a.cfg.saver != nil {
		copts = append(copts, kernel.WithCheckpointer(a.cfg.saver))
	} else if a.cfg.sessions != nil {
		// Session mode keeps no kernel checkpoints: fail loud instead of
		// silently writing to the in-memory default nobody reads.
		copts = append(copts, kernel.WithCheckpointer(noCheckpointsSaver{}))
	}
	if a.cfg.store != nil {
		copts = append(copts, kernel.WithStore(a.cfg.store))
	}
	r, err := g.Compile(copts...)
	if err != nil {
		return nil, err
	}
	a.r = r
	return a, nil
}

// Hook names (HookLister).
const (
	hookBeforeAgent = "before_agent"
	hookBeforeModel = "before_model"
	hookAfterModel  = "after_model"
	hookAfterAgent  = "after_agent"
	hookWrapModel   = "wrap_model_call"
	hookWrapTool    = "wrap_tool_call"
)

// HookLister lets a middleware that has every hook method (a wrapper such
// as Restrict) name the hooks it takes part in.
type HookLister interface{ Hooks() []string }

// takes reports whether mw implements T and, when it lists its hooks,
// lists name.
func takes[T any](mw Middleware, name string) bool {
	if _, ok := mw.(T); !ok {
		return false
	}
	if hl, ok := mw.(HookLister); ok {
		return slices.Contains(hl.Hooks(), name)
	}
	return true
}

// hooksOf lists the middleware taking part in hook interface T, in order.
func hooksOf[T any](mws []Middleware, name string) (names []string, hooks []T) {
	for _, mw := range mws {
		if h, ok := mw.(T); ok && takes[T](mw, name) {
			names, hooks = append(names, mw.Name()), append(hooks, h)
		}
	}
	return names, hooks
}

func reversed[T any](xs []T) []T {
	out := make([]T, len(xs))
	for i, x := range xs {
		out[len(xs)-1-i] = x
	}
	return out
}

// build wires START → before_agent… → [before_model… → model →
// after_model (reversed)… → tools per call ↺] → after_agent (reversed)… → END.
func (a *Agent) build(g *kernel.Graph) *kernel.Graph {
	baNames, ba := hooksOf[BeforeAgentHook](a.cfg.mws, hookBeforeAgent)
	bmNames, bm := hooksOf[BeforeModelHook](a.cfg.mws, hookBeforeModel)
	amNames, am := hooksOf[AfterModelHook](a.cfg.mws, hookAfterModel)
	aaNames, aa := hooksOf[AfterAgentHook](a.cfg.mws, hookAfterAgent)
	amNames, am = reversed(amNames), reversed(am)
	aaNames, aa = reversed(aaNames), reversed(aa)

	node := func(mw, hook string) string { return mw + "." + hook }
	a.topo = newTopology()
	addNode := func(n string, fn kernel.Node) {
		g.AddNode(n, fn)
		a.topo.nodes[n] = fn
	}
	addEdge := func(from, to string) {
		g.AddEdge(from, to)
		if from == kernel.START {
			a.topo.start = to
		} else {
			a.topo.edges[from] = append(a.topo.edges[from], to)
		}
	}
	a.loopEntry = "model"
	if len(bm) > 0 {
		a.loopEntry = node(bmNames[0], "before_model")
	}
	a.exit = kernel.END
	if len(aa) > 0 {
		a.exit = node(aaNames[0], "after_agent")
	}

	chain := func(names []string, hook string, fns []func(context.Context, *Context) error, then string) string {
		first := then
		for i := len(fns) - 1; i >= 0; i-- {
			n := node(names[i], hook)
			addNode(n, a.hookNode(a.protectNode(names[i], hook, fns[i])))
			addEdge(n, first)
			first = n
		}
		return first
	}
	fnsOf := func(n int, f func(int) func(context.Context, *Context) error) []func(context.Context, *Context) error {
		out := make([]func(context.Context, *Context) error, n)
		for i := range out {
			out[i] = f(i)
		}
		return out
	}

	start := chain(baNames, "before_agent", fnsOf(len(ba), func(i int) func(context.Context, *Context) error { return ba[i].BeforeAgent }), a.loopEntry)
	addEdge(kernel.START, start)
	chain(bmNames, "before_model", fnsOf(len(bm), func(i int) func(context.Context, *Context) error { return bm[i].BeforeModel }), "model")
	addNode("model", a.modelNode)

	// after_model hooks run in reverse order; the last one routes.
	last := "model"
	for i := range am {
		n := node(amNames[i], "after_model")
		addNode(n, a.hookNode(a.protectNode(amNames[i], "after_model", am[i].AfterModel)))
		addEdge(last, n)
		last = n
	}
	g.AddSendEdges(last, a.route, "tools", a.exit) // declared: drawn by Topology, checked at run time
	a.topo.sendFrom, a.topo.route = last, a.route
	addNode("tools", a.toolNode)
	if a.cfg.batch == nil {
		addEdge("tools", a.loopEntry)
	} else {
		// batched calls: the join sends the next batch of the reply, or
		// goes back to the model once none is left
		addNode("tools_done", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			if sends := a.toolSends(s); len(sends) > 0 {
				return &kernel.Command{Send: sends}, nil
			}
			return kernel.Goto(a.loopEntry), nil
		})
		addEdge("tools", "tools_done")
	}

	prev := ""
	for i := range aa {
		n := node(aaNames[i], "after_agent")
		addNode(n, a.hookNode(a.protectNode(aaNames[i], "after_agent", aa[i].AfterAgent)))
		if prev != "" {
			addEdge(prev, n)
		}
		prev = n
	}
	return g
}

// route sends every pending tool call to its own tools task, else exits.
func (a *Agent) route(s kernel.State) []kernel.Send {
	if sends := a.toolSends(s); len(sends) > 0 {
		return sends
	}
	if a.exit == kernel.END {
		return nil
	}
	return []kernel.Send{{Node: a.exit}}
}

func (a *Agent) toolSends(s kernel.State) []kernel.Send {
	var out []kernel.Send
	pending := PendingToolUses(Messages.Shared(s)) // read-only scan
	if a.cfg.batch != nil && len(pending) > 0 {
		pending = pending[:max(1, min(len(pending), a.cfg.batch(pending)))]
	}
	for _, u := range pending {
		out = append(out, kernel.Send{Node: "tools", Update: []kernel.Write{toolCallArg.Set(u)}})
	}
	return out
}
