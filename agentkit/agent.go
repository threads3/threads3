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
	"iter"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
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
	store     kvstore.Store
	settings  ModelSettings
	steer     SteerQueue
	commit    func(context.Context, Commit)
	after     func(context.Context, Commit)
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
	g := a.build(kernel.New(channels...))
	copts := []kernel.CompileOption{kernel.WithRecursionLimit(a.cfg.limit), kernel.WithMaxConcurrency(a.cfg.parallel),
		kernel.WithMultitask(a.cfg.multitask), kernel.WithDurability(a.cfg.durable)}
	if a.cfg.saver != nil {
		copts = append(copts, kernel.WithCheckpointer(a.cfg.saver))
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
			g.AddNode(n, a.hookNode(a.protectNode(names[i], hook, fns[i])))
			g.AddEdge(n, first)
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
	g.AddEdge(kernel.START, start)
	chain(bmNames, "before_model", fnsOf(len(bm), func(i int) func(context.Context, *Context) error { return bm[i].BeforeModel }), "model")
	g.AddNode("model", a.modelNode)

	// after_model hooks run in reverse order; the last one routes.
	last := "model"
	for i := range am {
		n := node(amNames[i], "after_model")
		g.AddNode(n, a.hookNode(a.protectNode(amNames[i], "after_model", am[i].AfterModel)))
		g.AddEdge(last, n)
		last = n
	}
	g.AddSendEdges(last, a.route, "tools", a.exit) // declared: drawn by Topology, checked at run time
	g.AddNode("tools", a.toolNode)
	if a.cfg.batch == nil {
		g.AddEdge("tools", a.loopEntry)
	} else {
		// batched calls: the join sends the next batch of the reply, or
		// goes back to the model once none is left
		g.AddNode("tools_done", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			if sends := a.toolSends(s); len(sends) > 0 {
				return &kernel.Command{Send: sends}, nil
			}
			return kernel.Goto(a.loopEntry), nil
		})
		g.AddEdge("tools", "tools_done")
	}

	prev := ""
	for i := range aa {
		n := node(aaNames[i], "after_agent")
		g.AddNode(n, a.hookNode(a.protectNode(aaNames[i], "after_agent", aa[i].AfterAgent)))
		if prev != "" {
			g.AddEdge(prev, n)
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

// runtime marks ctx as this agent's and returns its Runtime.
func (a *Agent) runtime(ctx context.Context) (context.Context, *Runtime) {
	ctx = context.WithValue(ctx, agentKey{}, a.cfg.name)
	rt := RuntimeOf(ctx)
	if rt == nil {
		rt = &Runtime{Agent: a.cfg.name}
	}
	rt.Models = a.cfg.models
	if a.cfg.observer != nil {
		ctx = context.WithValue(ctx, observerKey{}, a.cfg.observer)
	}
	return ctx, rt
}

func (a *Agent) hookNode(fn func(context.Context, *Context) error) kernel.Node {
	return func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
		ctx, rt := a.runtime(ctx)
		c := &Context{State: s, Thread: rt.Thread, Runtime: rt}
		if err := fn(ctx, c); err != nil {
			return nil, err
		}
		if added, replaced := appended(c.writes); len(added) > 0 || replaced || len(c.writes) > 0 {
			a.project(ctx, Commit{Thread: rt.Thread, Node: "hooks", Messages: added, Replaced: replaced, Steered: written[string](c.writes, steerApplied.Name()), Writes: c.writes})
		}
		cmd := kernel.Update(c.writes...)
		return cmd, a.jump(cmd, c.jump, s.With(c.writes...))
	}
}

// written decodes the values a channel received in ws (append channels).
func written[T any](ws []kernel.Write, channel string) []T {
	var out []T
	for _, w := range ws {
		var vs []T
		if w.Channel == channel && json.Unmarshal(w.Value, &vs) == nil {
			out = append(out, vs...)
		}
	}
	return out
}

// appended lists the messages a hook's writes add; replaced reports a
// rewrite of the history (RemoveAll), whose result is then added.
func appended(ws []kernel.Write) (added []schema.Message, replaced bool) {
	for _, w := range ws {
		if w.Channel != Messages.Name() {
			continue
		}
		var msgs []schema.Message
		if json.Unmarshal(w.Value, &msgs) != nil {
			continue
		}
		for _, m := range msgs {
			if m.ID == RemoveAll {
				replaced, added = true, nil
				continue
			}
			added = append(added, m)
		}
	}
	return added, replaced
}

// jump sets cmd's routing for j on state s ("" = the node's edges).
func (a *Agent) jump(cmd *kernel.Command, j Jump, s kernel.State) error {
	switch j {
	case "":
	case JumpEnd:
		cmd.Goto = []string{a.exit}
	case JumpModel:
		cmd.Goto = []string{a.loopEntry}
	case JumpTools:
		cmd.Send = a.toolSends(s)
		if len(cmd.Send) == 0 {
			cmd.Goto = []string{a.loopEntry}
		}
	default:
		return fmt.Errorf("agentkit: unknown jump %q", j)
	}
	return nil
}

func (a *Agent) systemPrompt(ctx context.Context, s kernel.State, rt *Runtime) string {
	parts := []string{a.cfg.system}
	for _, p := range a.prompts {
		parts = append(parts, p(ctx, s, rt))
	}
	if a.cfg.output != nil {
		parts = append(parts, a.outputInstruction(a.native(a.model, a.tools)))
	}
	var out []string
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, "\n\n")
}

func (a *Agent) modelNode(ctx context.Context, s kernel.State) (*kernel.Command, error) {
	ctx, rt := a.runtime(ctx)
	// the request shares the state's list, clipped to its length so an
	// append copies instead of writing into the capacity the next fold may
	// claim (growAppend); wrappers never assign into it or edit a message's
	// content in place (they copy first — the mwtest contract), so a long
	// thread is not copied per call
	req := &ModelRequest{Model: a.model, System: a.systemPrompt(ctx, s, rt), Messages: slices.Clip(Messages.Shared(s)), Tools: a.tools,
		Settings: a.cfg.settings, State: s, Runtime: rt}
	a.prepareOutput(req)
	// one flag per model step: set when an attempt failed after streaming
	// part of its output, so retry / fallback wrappers do not send a
	// second answer after it (a finished reply a wrapper rejects, e.g. a
	// refusal, may still fall back)
	ctx = context.WithValue(ctx, streamedKey{}, new(atomic.Bool))
	handler := a.callModel
	for _, w := range reversed(a.wrapModel) {
		next := handler
		handler = func(ctx context.Context, r *ModelRequest) (*ModelResponse, error) {
			return w.WrapModelCall(ctx, r, next)
		}
	}
	resp, err := handler(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp == nil || resp.Message == nil {
		return nil, errors.New("agentkit: model call returned no message")
	}
	msg := normalizeReply(*resp.Message)
	// messages a wrapper added for the reply's context (steered input) are
	// projected before the reply
	before, replaced := appended(resp.Writes)
	// a reply is a new message: a provider reusing an id (fixed-id
	// gateways, proxies) must not make it replace a stored one (Messages
	// replaces by id) — the earlier reply and its tool calls would vanish
	taken := func(m schema.Message) bool { return m.ID == msg.ID }
	if slices.ContainsFunc(Messages.Shared(s), taken) || slices.ContainsFunc(before, taken) {
		msg.ID = id.New("msg")
	}
	// a wrapper's writes describe the context the reply was produced from
	// (e.g. a history fold), so they apply before the reply is appended
	ws := append(slices.Clone(resp.Writes), Messages.Set([]schema.Message{msg}))
	a.project(ctx, Commit{Thread: rt.Thread, Node: "model", Messages: append(before, msg), Writes: ws, Replaced: replaced,
		Steered: written[string](resp.Writes, steerApplied.Name())})
	cmd := kernel.Update(ws...)
	return cmd, a.jump(cmd, resp.Jump, s.With(ws...))
}

type streamedKey struct{}

// streamed reports whether a call of the model step ctx belongs to failed
// after streaming part of its output (text or thinking deltas): the
// consumer has seen half an answer, trying again would show it a second.
func streamed(ctx context.Context) bool {
	f, ok := ctx.Value(streamedKey{}).(*atomic.Bool)
	return ok && f.Load()
}

func normalizeReply(m schema.Message) schema.Message {
	if m.ID == "" {
		m.ID = id.New("msg")
	}
	m.Role = schema.RoleAssistant
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC()
	}
	seen := map[string]bool{}
	m.Content = append([]schema.Block(nil), m.Content...)
	for i, b := range m.Content {
		if b.Type != schema.BlockToolUse {
			continue
		}
		if b.ToolCallID == "" || seen[b.ToolCallID] {
			m.Content[i].ToolCallID = id.New("call")
		}
		if len(b.Input) == 0 {
			m.Content[i].Input = json.RawMessage(`{}`)
		}
		seen[m.Content[i].ToolCallID] = true
	}
	return m
}

// delta is the custom stream payload of model deltas and forwarded
// sub-agent events (Agent marks it; Path is the sub-agent chain).
type delta struct {
	Agent   string          `json:"agent_delta"`
	Path    []string        `json:"path,omitempty"`
	Tasks   []string        `json:"tasks,omitempty"`
	Kind    string          `json:"kind"`
	Text    string          `json:"text,omitempty"`
	Message *schema.Message `json:"message,omitempty"`
	Tool    *ToolEvent      `json:"tool,omitempty"`
	// tool_call_delta only
	Index      int    `json:"index,omitempty"`
	ToolCallID string `json:"tool_call_id,omitempty"`
	ToolName   string `json:"tool_name,omitempty"`
}

const (
	kindMessage       = "message"
	kindToolStart     = "tool_start"
	kindToolResult    = "tool_result"
	kindSubagentStart = "subagent_start"
	kindSubagentEnd   = "subagent_end"
)

func (a *Agent) callModel(ctx context.Context, r *ModelRequest) (*ModelResponse, error) {
	st := r.Settings
	req := &model.Request{System: r.System, Messages: closeDangling(r.Messages), ToolChoice: r.ToolChoice, ResponseFormat: r.ResponseFormat,
		MaxOutputTokens: st.MaxOutputTokens, Temperature: st.Temperature, TopP: st.TopP, Stop: st.Stop, Thinking: st.Thinking, Options: st.Options}
	for _, t := range r.Tools {
		sp := t.Spec()
		req.Tools = append(req.Tools, model.ToolDef{Name: sp.Name, Description: sp.Description, InputSchema: sp.InputSchema})
	}
	a.restoreOutputTool(r, req)
	if a.cfg.modelLog != nil {
		capture := &model.Capture{}
		ctx = model.WithCapture(ctx, capture)
		start := time.Now()
		var resp *ModelResponse
		var err error
		defer func() {
			var msg *schema.Message
			if resp != nil {
				msg = resp.Message
			}
			a.logModelCall(ctx, r.Model, req, start, msg, err, capture)
		}()
		resp, err = a.streamModel(ctx, r, req)
		return resp, err
	}
	return a.streamModel(ctx, r, req)
}

func (a *Agent) streamModel(ctx context.Context, r *ModelRequest, req *model.Request) (*ModelResponse, error) {
	stream, err := r.Model.Stream(ctx, req)
	if err != nil {
		return nil, err
	}
	partial := false
	msg, err := model.Collect(stream, func(ev model.StreamEvent) {
		switch ev.Type {
		case model.EventTextDelta, model.EventThinkingDelta:
			partial = true
			kernel.Emit(ctx, delta{Agent: a.cfg.name, Kind: ev.Type, Text: ev.Delta})
		case model.EventToolCallDelta:
			// provisional: the finished message's tool_use block is authoritative
			kernel.Emit(ctx, delta{Agent: a.cfg.name, Kind: ev.Type, Text: ev.Delta, Index: ev.Index, ToolCallID: ev.ToolCallID, ToolName: ev.ToolName})
		}
	})
	if err != nil {
		if f, ok := ctx.Value(streamedKey{}).(*atomic.Bool); ok && partial {
			f.Store(true)
		}
		return nil, err
	}
	return &ModelResponse{Message: msg}, nil
}

func (a *Agent) toolNode(ctx context.Context, s kernel.State) (*kernel.Command, error) {
	ctx, rt := a.runtime(ctx)
	u := toolCallArg.Get(s)
	call := &ToolCall{ID: u.ID, Name: u.Name, Input: u.Input, Tool: a.byName[u.Name], State: s, Runtime: rt}
	tc := &toolCtx{state: s, callID: u.ID}
	ctx = context.WithValue(ctx, toolCtxKey{}, tc)
	handler := a.toolHandler()
	tc.nested = func(ctx context.Context, name string, input json.RawMessage) (tool.Result, error) {
		tc.mu.Lock()
		tc.calls++
		nid := fmt.Sprintf("%s-j%d", u.ID, tc.calls)
		tc.mu.Unlock()
		raw, err := kernel.Journal(ctx, "call:"+nid, func() (json.RawMessage, error) {
			res, err := handler(ctx, &ToolCall{ID: nid, Name: name, Input: input, Tool: a.byName[name], State: s, Runtime: rt})
			if err != nil {
				return nil, err
			}
			return json.Marshal(res)
		})
		if err != nil {
			return tool.Result{}, err
		}
		var res tool.Result
		err = json.Unmarshal(raw, &res)
		return res, err
	}
	start := time.Now()
	kernel.Emit(ctx, delta{Agent: a.cfg.name, Kind: kindToolStart, Tool: &ToolEvent{ID: u.ID, Name: u.Name, Input: u.Input}})
	res, err := handler(ctx, call)
	if err != nil {
		var ie infraErr
		if errors.As(err, &ie) {
			return nil, ie.err // checkpointer / durability failure: abort step so recovery retries
		}
		if kernel.IsInterrupt(err) || ctx.Err() != nil || errors.Is(err, kernel.ErrLeaseLost) {
			return nil, err // a pause, lost lease, or cancelled run: the call is not finished
		}
		res = tool.TextResult("error: "+err.Error(), true)
	}
	kernel.Emit(ctx, delta{Agent: a.cfg.name, Kind: kindToolResult, Tool: &ToolEvent{
		ID: u.ID, Name: u.Name, Input: u.Input, Output: toolResultText(res), IsError: res.IsError, Duration: time.Since(start),
	}})
	msg := schema.Message{ID: id.New("msg"), Role: schema.RoleUser, CreatedAt: time.Now().UTC(), Content: []schema.Block{{
		Type: schema.BlockToolResult, ToolCallID: u.ID, ToolName: u.Name, IsError: res.IsError, Content: res.Content}}}
	cmd := kernel.Update(append([]kernel.Write{Messages.Set([]schema.Message{msg})}, tc.writes...)...)
	a.project(ctx, Commit{Thread: rt.Thread, Node: "tools", Messages: []schema.Message{msg}, Call: &u, Result: &res, Writes: tc.writes, Denied: tc.denied})
	if tc.end {
		cmd.Goto = []string{a.exit}
	}
	return cmd, nil
}

// toolHandler is execTool wrapped in the wrap_tool_call chain.
func (a *Agent) toolHandler() ToolHandler {
	handler := a.execTool
	for _, w := range reversed(a.wrapTool) {
		next := handler
		handler = func(ctx context.Context, c *ToolCall) (tool.Result, error) { return w.WrapToolCall(ctx, c, next) }
	}
	return handler
}

func (a *Agent) execTool(ctx context.Context, c *ToolCall) (tool.Result, error) {
	if c.Tool == nil {
		return tool.TextResult(fmt.Sprintf("unknown tool %q", c.Name), true), nil
	}
	spec := c.Tool.Spec()
	if err := tool.Validate(spec, c.Input); err != nil {
		return tool.TextResult("invalid arguments: "+err.Error(), true), nil
	}
	info, _ := kernel.Info(ctx)
	call := tool.Call{RunID: info.ThreadID, TaskID: info.ThreadID, Agent: a.cfg.name, CallID: c.ID, AttemptID: fmt.Sprintf("%s#%d", c.ID, info.Attempt),
		IdempotencyKey: info.ThreadID + "/" + c.ID, Input: c.Input, Workdir: a.cfg.workdir, Sandbox: a.cfg.sandbox,
		Emit: func(typ string, data any) {
			kernel.Emit(ctx, map[string]any{"tool_event": typ, "call_id": c.ID, "data": data})
		},
		Custom: func(name string, v any) {
			kernel.Emit(ctx, map[string]any{"tool_event": name, "call_id": c.ID, "data": v})
		}}
	if guarded(spec) && !a.cfg.noEffectGuard {
		rc, err := kernel.BeginEffect(ctx, ApprovalRequest{CallID: c.ID, Tool: c.Name, Args: c.Input, Kind: KindOutcomeUnknown})
		if err != nil {
			if kernel.IsInterrupt(err) {
				return tool.Result{}, err
			}
			return tool.Result{}, infraErr{err}
		}
		if rc.Applied {
			return tool.TextResult(strings.TrimSpace("This call was interrupted, and an operator confirmed it took effect. "+rc.Note), false), nil
		}
	}
	if spec.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, spec.Timeout)
		defer cancel()
	}
	return c.Tool.Execute(tool.WithCall(ctx, call), call)
}

type infraErr struct{ err error }

func (e infraErr) Error() string { return e.err.Error() }
func (e infraErr) Unwrap() error { return e.err }

// guarded tools must not run twice after a crash: exec and external
// writes that are not declared idempotent (workspace writes re-run).
func guarded(s tool.Spec) bool {
	return !s.Idempotent && (s.Effect == tool.EffectExec || s.Effect == tool.EffectExternalWrite)
}

// Input starts or resumes a thread.
type Input = *kernel.Input

// Prompt is new user input.
func Prompt(text string) Input { return kernel.Values(Messages.Set([]schema.Message{UserText(text)})) }

// UserMessages is new input of whole messages (images, documents).
func UserMessages(msgs ...schema.Message) Input {
	msgs = slices.Clone(msgs)
	for i := range msgs {
		// an id lets middleware replace the message later (media offload)
		if msgs[i].ID == "" {
			msgs[i].ID = id.New("msg")
		}
		if msgs[i].CreatedAt.IsZero() {
			msgs[i].CreatedAt = time.Now().UTC()
		}
	}
	return kernel.Values(Messages.Set(msgs))
}

// Resume answers the thread's single pending interrupt.
func Resume(v any) Input { return kernel.Resume(v) }

// ResumeEach answers several pending interrupts by their IDs (see
// Requests / Decide for approvals).
func ResumeEach(vs map[string]any) Input { return kernel.ResumeEach(vs) }

// Continue resumes a thread after a crash or a static pause.
func Continue() Input { return nil }

// Result is the outcome of one Invoke.
type Result struct {
	Thread     string
	Messages   []schema.Message
	Interrupts []kernel.PendingInterrupt
	State      kernel.State
}

// Text is the last assistant message's text.
func (r *Result) Text() string {
	for i := len(r.Messages) - 1; i >= 0; i-- {
		if r.Messages[i].Role == schema.RoleAssistant {
			return TextOf(r.Messages[i])
		}
	}
	return ""
}

// Usage sums the token usage of the thread's assistant replies (Known is
// false when any reply's usage was not reported).
func (r *Result) Usage() schema.Usage {
	u := schema.Usage{Known: true}
	for _, m := range r.Messages {
		if m.Role != schema.RoleAssistant {
			continue
		}
		if m.Usage == nil || !m.Usage.Known {
			u.Known = false
			continue
		}
		u.Add(m.Usage)
	}
	return u
}

// Interrupted reports whether the thread waits for a human.
func (r *Result) Interrupted() bool { return len(r.Interrupts) > 0 }

// ErrNoOutput reports a run that ended without a structured answer.
var ErrNoOutput = errors.New("agentkit: the agent gave no structured answer")

// ErrInterrupted reports a convenience call (Run, StreamText) that paused
// waiting for a human interrupt or approval. Use Invoke / Chat / Stream to
// inspect and resume interrupts.
var ErrInterrupted = errors.New("agentkit: run paused for approval")

// Output decodes the structured answer (WithOutput / WithResponseSchema).
func Output[T any](r *Result) (T, error) {
	var out T
	raw, ok := StructuredResponse.Lookup(r.State)
	if !ok || len(raw) == 0 {
		return out, ErrNoOutput
	}
	return out, json.Unmarshal(raw, &out)
}

// Invoke runs the thread ("" = a new one) to its end or next interrupt.
func (a *Agent) Invoke(ctx context.Context, thread string, in Input, opts ...InvokeOption) (*Result, error) {
	if thread == "" {
		thread = id.New("thread")
	}
	res, err := a.r.Invoke(ctx, threadConfig(thread, opts), in)
	if err == nil {
		a.prune(ctx, thread)
	}
	return a.result(thread, res), err
}

// prune applies WithHistoryLimit (best effort: a failed prune only keeps
// more history).
func (a *Agent) prune(ctx context.Context, thread string) {
	if a.cfg.history <= 0 {
		return
	}
	if _, ok := a.cfg.saver.(checkpoint.Pruner); ok {
		_, _ = a.r.Prune(context.WithoutCancel(ctx), thread, a.cfg.history)
	}
}

// Run is Invoke on a new thread returning the answer text.
func (a *Agent) Run(ctx context.Context, prompt string, opts ...InvokeOption) (string, error) {
	res, err := a.Invoke(ctx, "", Prompt(prompt), opts...)
	if err != nil {
		return "", err
	}
	if res.Interrupted() {
		return "", fmt.Errorf("%w on thread %s", ErrInterrupted, res.Thread)
	}
	return res.Text(), nil
}

func (a *Agent) result(thread string, res *kernel.Result) *Result {
	if res == nil {
		return &Result{Thread: thread}
	}
	return &Result{Thread: thread, Messages: Messages.Get(res.State), Interrupts: res.Interrupts, State: res.State}
}

// EventKind classifies agent stream events.
type EventKind string

const (
	// EventText / EventThinking carry model output deltas.
	EventText     EventKind = "text"
	EventThinking EventKind = "thinking"
	// EventToolCallDelta carries a fragment of a tool call's JSON input as
	// the model writes it (Text = the fragment, ToolCall names the call;
	// providers send the id and name on the first fragment of a block at
	// least, so join fragments by ToolCall.Index). Provisional: the tool_use
	// block of the finished EventMessage is authoritative.
	EventToolCallDelta EventKind = "tool_call_delta"
	// EventToolStart fires right before a tool executes (Tool carries ID,
	// Name and Input).
	EventToolStart EventKind = "tool_start"
	// EventToolResult fires right after a tool finishes (Tool carries ID,
	// Name, Input, Output, IsError and Duration).
	EventToolResult EventKind = "tool_result"
	// EventMessage carries a finished assistant reply or a tool result.
	EventMessage EventKind = "message"
	// EventInterrupt carries the pauses waiting for a human.
	EventInterrupt EventKind = "interrupt"
	// EventCustom carries tool and middleware events.
	EventCustom EventKind = "custom"
	// EventSubagentStart / EventSubagentEnd mark a sub-agent task (Text is
	// its description / final report; Path and Tasks name it).
	EventSubagentStart EventKind = "subagent_start"
	EventSubagentEnd   EventKind = "subagent_end"
)

// Event is one agent stream item.
type Event struct {
	Kind EventKind
	// Agent is the agent that produced the event; Path is the chain of
	// sub-agents below the streamed one (empty = the streamed agent).
	Agent string
	Path  []string
	// Tasks is parallel to Path: the id of each sub-agent task (the call
	// that started it), telling parallel runs of one sub-agent apart.
	Tasks      []string
	Node       string
	Text       string
	Message    *schema.Message
	Interrupts []kernel.PendingInterrupt
	Custom     json.RawMessage
	// ToolCall: EventToolCallDelta only.
	ToolCall *ToolCallDelta
	// Tool: EventToolStart and EventToolResult only.
	Tool *ToolEvent
}

// ToolEvent describes a tool execution lifecycle event (EventToolStart /
// EventToolResult).
type ToolEvent struct {
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input,omitempty"`
	Output   string          `json:"output,omitempty"`
	IsError  bool            `json:"is_error,omitempty"`
	Duration time.Duration   `json:"duration,omitempty"`
}

func toolResultText(res tool.Result) string {
	var parts []string
	for _, b := range res.Content {
		if b.Type == schema.BlockText && b.Text != "" {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// ToolCallDelta names the tool call an EventToolCallDelta belongs to: the
// content block index of the reply, and the call id / tool name when the
// provider sent them with this fragment.
type ToolCallDelta struct {
	Index int
	ID    string
	Name  string
}

// Stream runs the thread as an iterator of events (the run executes in
// its own goroutine; see kernel.Runnable.Events):
//
//	for ev, err := range a.Stream(ctx, thread, agentkit.Prompt("hi")) {
//		if ev.Kind == agentkit.EventText { fmt.Print(ev.Text) }
//	}
//
// Events forwarded by sub-agents running in parallel arrive interleaved,
// each tagged with its Agent and Path.
func (a *Agent) Stream(ctx context.Context, thread string, in Input, opts ...InvokeOption) iter.Seq2[Event, error] {
	if thread == "" {
		thread = id.New("thread") // a new thread, like Invoke
	}
	return func(yield func(Event, error) bool) {
		for ev, err := range a.r.Events(ctx, threadConfig(thread, opts), in) {
			if err != nil {
				yield(Event{}, err)
				return
			}
			for _, out := range a.convert(ev) {
				if !yield(out, nil) {
					return
				}
			}
		}
		a.prune(ctx, thread)
	}
}

func (a *Agent) convert(ev kernel.Event) []Event {
	switch ev.Kind {
	case kernel.EventCustom:
		var d delta
		if json.Unmarshal(ev.Value, &d) != nil || d.Agent == "" {
			return []Event{{Kind: EventCustom, Agent: a.cfg.name, Node: ev.Node, Custom: ev.Value}}
		}
		out := Event{Kind: EventText, Agent: d.Agent, Path: d.Path, Tasks: d.Tasks, Node: ev.Node, Text: d.Text, Message: d.Message, Tool: d.Tool}
		switch d.Kind {
		case model.EventThinkingDelta:
			out.Kind = EventThinking
		case model.EventToolCallDelta:
			out.Kind, out.ToolCall = EventToolCallDelta, &ToolCallDelta{Index: d.Index, ID: d.ToolCallID, Name: d.ToolName}
		case kindToolStart:
			out.Kind = EventToolStart
		case kindToolResult:
			out.Kind = EventToolResult
		case kindMessage:
			out.Kind = EventMessage
		case kindSubagentStart:
			out.Kind = EventSubagentStart
		case kindSubagentEnd:
			out.Kind = EventSubagentEnd
		}
		return []Event{out}
	case kernel.EventUpdates:
		var out []Event
		for _, w := range ev.Writes {
			if w.Channel != Messages.Name() {
				continue
			}
			var msgs []schema.Message
			if json.Unmarshal(w.Value, &msgs) == nil {
				for i := range msgs {
					out = append(out, Event{Kind: EventMessage, Agent: a.cfg.name, Node: ev.Node, Message: &msgs[i]})
				}
			}
		}
		return out
	case kernel.EventInterrupt:
		return []Event{{Kind: EventInterrupt, Agent: a.cfg.name, Interrupts: ev.Interrupts}}
	}
	return nil
}

// Forward re-emits an event of sub-agent child (text, thinking, messages,
// sub-agent lifecycle) into the stream of the agent whose tool is running
// (LangGraph's subgraph streaming): it arrives with Path = [child,
// …deeper]. Call it from a tool while ranging over the child's Stream;
// other kinds are dropped (the child keeps them in its own thread).
func Forward(ctx context.Context, child string, ev Event) { ForwardTask(ctx, child, "", ev) }

// ForwardTask is Forward naming the task (Event.Tasks) the child runs.
func ForwardTask(ctx context.Context, child, task string, ev Event) {
	d := delta{Agent: ev.Agent, Path: append([]string{child}, ev.Path...), Tasks: append([]string{task}, ev.Tasks...), Text: ev.Text, Message: ev.Message, Tool: ev.Tool}
	switch ev.Kind {
	case EventText:
		d.Kind = model.EventTextDelta
	case EventThinking:
		d.Kind = model.EventThinkingDelta
	case EventToolCallDelta:
		d.Kind = model.EventToolCallDelta
		if tc := ev.ToolCall; tc != nil {
			d.Index, d.ToolCallID, d.ToolName = tc.Index, tc.ID, tc.Name
		}
	case EventToolStart:
		d.Kind = kindToolStart
	case EventToolResult:
		d.Kind = kindToolResult
	case EventMessage:
		d.Kind = kindMessage
	case EventSubagentStart:
		d.Kind = kindSubagentStart
	case EventSubagentEnd:
		d.Kind = kindSubagentEnd
	default:
		return
	}
	kernel.Emit(ctx, d)
}

// SubagentLifecycle streams the start (text = description) or end (text
// = final report) of sub-agent task under child.
func SubagentLifecycle(ctx context.Context, child, task string, end bool, text string) {
	d := delta{Agent: child, Path: []string{child}, Tasks: []string{task}, Kind: kindSubagentStart, Text: text}
	if end {
		d.Kind = kindSubagentEnd
	}
	kernel.Emit(ctx, d)
}

// BatchResult is one Batch item.
type BatchResult struct {
	Result *Result
	Err    error
}

// Batch runs inputs on new threads concurrently, at most concurrency at a
// time (≤ 0 = all at once), and returns their results in input order
// (LangChain's batch). Cancelling ctx stops the runs not yet finished.
func (a *Agent) Batch(ctx context.Context, inputs []Input, concurrency int, opts ...InvokeOption) []BatchResult {
	out := make([]BatchResult, len(inputs))
	if concurrency <= 0 || concurrency > len(inputs) {
		concurrency = len(inputs)
	}
	sem := make(chan struct{}, max(concurrency, 1))
	var wg sync.WaitGroup
	for i, in := range inputs {
		wg.Go(func() {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				out[i].Err = ctx.Err()
				return
			}
			out[i].Result, out[i].Err = a.Invoke(ctx, "", in, opts...)
		})
	}
	wg.Wait()
	return out
}

// State returns the thread's latest snapshot.
func (a *Agent) State(ctx context.Context, thread string) (*kernel.Snapshot, error) {
	return a.r.GetState(ctx, kernel.Thread(thread))
}

// Graph exposes the compiled kernel graph (history, time travel,
// UpdateState).
func (a *Agent) Graph() *kernel.Runnable { return a.r }

// Mermaid renders the agent's kernel graph (the middleware hook nodes
// included) as a Mermaid flowchart; see kernel.Graph.Mermaid.
func (a *Agent) Mermaid() string { return a.r.Mermaid() }

// Name is the agent's name.
func (a *Agent) Name() string { return a.cfg.name }
