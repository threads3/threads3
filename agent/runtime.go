package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/egressscan"
	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/internal/secretflow"
	"github.com/threads3/threads3/internal/toolflow"
	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/vault"
)

const inputPrefix = "agent/input/"

var errToolPaused = errors.New("agent: tool paused")
var errModelPaused = errors.New("agent: model paused")

// Config configures a durable agent.
type Config struct {
	Name         string
	SystemPrompt string
	Model        model.Model
	Tools        []tool.Tool
	Middleware   []Middleware
	Store        log.Store
	// KV is the agent's long-term store, shared across threads.
	KV kv.Store
	// Vault resolves {{secret:name}} templates at the durable tool execution
	// boundary and redacts exact values before outcomes are memoized.
	// nil disables substitution; tools may preserve templates when their
	// input is delegated prompt text rather than credentials.
	Vault vault.Vault

	// Workdir is the working directory relative-path tools run in.
	Workdir string

	Output *OutputSpec

	MaxOutputTokens int
	Temperature     *float64
	TopP            *float64
	Stop            []string
	Thinking        *model.Thinking
	Options         map[string]json.RawMessage

	MaxTurns         int
	MaxParallelTools int
	Durability       durable.Durability
	Multitask        durable.Multitask
	SnapshotEvery    int64
	RequestLog       bool
	Callbacks        CallbacksConfig
}

// Agent is a durable conversational agent. A thread never ends after an
// answer; it waits for the next input, so later Invoke calls continue the
// same execution instead of replaying a finished one.
type Agent struct {
	cfg          Config
	store        log.Store
	registry     *tool.Registry
	mws          []Middleware
	nativeOutput bool
	events       eventBroker
}

// New validates cfg and constructs an Agent. Store defaults to memory.
func New(cfg Config) (*Agent, error) {
	if cfg.Model == nil {
		return nil, errors.New("agent: nil model")
	}
	if cfg.Store == nil {
		cfg.Store = log.NewMemory()
	}
	if cfg.MaxTurns == 0 {
		cfg.MaxTurns = DefaultMaxTurns
	}
	if cfg.MaxTurns < 0 {
		return nil, errors.New("agent: negative MaxTurns")
	}
	reg := tool.NewRegistry()
	for _, t := range cfg.Tools {
		if t == nil {
			return nil, errors.New("agent: nil tool")
		}
		if err := reg.Register(t); err != nil {
			return nil, err
		}
	}
	mws := make([]Middleware, 0, len(cfg.Middleware))
	for _, mw := range cfg.Middleware {
		if reg, ok := mw.(callbackRegistration); ok {
			cfg.Callbacks.Handlers = append(cfg.Callbacks.Handlers, reg.handlers...)
			continue
		}
		mws = append(mws, mw)
	}
	cfg.Middleware = mws
	seen := map[string]bool{}
	for _, mw := range cfg.Middleware {
		if mw == nil {
			return nil, errors.New("agent: nil middleware")
		}
		if mw.Name() == "" {
			return nil, errors.New("agent: middleware without a name")
		}
		if seen[mw.Name()] {
			return nil, fmt.Errorf("agent: duplicate middleware %q", mw.Name())
		}
		seen[mw.Name()] = true
		if p, ok := mw.(ToolProvider); ok {
			for _, t := range p.Tools() {
				if t == nil {
					return nil, fmt.Errorf("agent: middleware %q provides a nil tool", mw.Name())
				}
				if err := reg.Register(t); err != nil {
					return nil, fmt.Errorf("agent: middleware %q: %w", mw.Name(), err)
				}
			}
		}
	}
	nativeOutput := false
	if cfg.Output != nil {
		if len(cfg.Output.Schema) == 0 || !json.Valid(cfg.Output.Schema) {
			return nil, errors.New("agent: output schema is not JSON")
		}
		if cfg.Output.Name == "" {
			o := *cfg.Output
			o.Name = OutputName
			cfg.Output = &o
		}
		nativeOutput = len(reg.All()) == 0 && cfg.Model.Capabilities().StructuredOutput
		if !nativeOutput {
			if err := reg.Register(tool.Func(outputToolSpec(cfg.Output), func(context.Context, tool.Call) (tool.Result, error) {
				return tool.TextResult("answer recorded", false), nil
			})); err != nil {
				return nil, err
			}
		}
	}
	a := &Agent{cfg: cfg, store: cfg.Store, registry: reg, mws: append([]Middleware(nil), cfg.Middleware...), nativeOutput: nativeOutput}
	return a, nil
}

// Middleware returns the agent's middleware chain in onion order.
func (a *Agent) Middleware() []Middleware {
	return append([]Middleware(nil), a.mws...)
}

// WithMiddleware returns a copy of the agent with ms merged into its
// middleware chain. A middleware named like an existing one replaces it in
// place; the original agent is unchanged. Model, tools, thread store and KV
// store are shared with the original.
func (a *Agent) WithMiddleware(ms ...Middleware) (*Agent, error) {
	cfg := a.cfg
	cfg.Middleware = append([]Middleware(nil), a.cfg.Middleware...)
	for _, mw := range ms {
		if mw == nil {
			cfg.Middleware = append(cfg.Middleware, mw)
			continue
		}
		replaced := false
		for i, existing := range cfg.Middleware {
			if existing.Name() == mw.Name() {
				cfg.Middleware[i] = mw
				replaced = true
				break
			}
		}
		if !replaced {
			cfg.Middleware = append(cfg.Middleware, mw)
		}
	}
	cfg.Callbacks.Handlers = append([]Handler(nil), a.cfg.Callbacks.Handlers...)
	return New(cfg)
}

// Input is one user input batch. Entries are application-owned log entries
// committed with the input step (for example pinned UI state); they must use
// registered entry types and be derivable from this input.
type Input struct {
	// Key, when set, uniquely identifies one logical input and deduplicates its retries.
	Key      string
	Messages []schema.Message
	Entries  []log.Entry
}

type inputPayload struct {
	Key      string           `json:"key,omitempty"`
	Messages []schema.Message `json:"messages"`
	Entries  []log.Entry      `json:"entries,omitempty"`
	// Steering marks input answers written by Steer. Ordinary input answers can
	// use the legacy bare-message array shape, so the shape alone cannot decide
	// whether message IDs are steering idempotency keys.
	Steering bool `json:"steering,omitempty"`
}

func (p *inputPayload) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '[' { // M3 answer shape: bare messages
		return json.Unmarshal(data, &p.Messages)
	}
	type alias inputPayload
	return json.Unmarshal(data, (*alias)(p))
}

// Prompt returns Input holding one user text message.
func Prompt(text string) Input {
	return Input{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}}
}

// Status is the agent-visible execution state.
type Status string

const (
	// StatusReady means the previous answer is complete and the thread is
	// waiting for the next user input.
	StatusReady Status = "ready"
	// StatusPaused means approval or another external answer is pending.
	StatusPaused Status = "paused"
	// StatusOutcomeUnknown means a non-idempotent effect needs reconciliation.
	StatusOutcomeUnknown Status = "outcome_unknown"
)

// TurnLimitPrompt asks whether an input that exhausted MaxTurns may continue
// with a fresh turn budget. A false answer abandons that input and the thread
// waits for the next user input.
type TurnLimitPrompt struct {
	MaxTurns int `json:"max_turns"`
}

// Result reports the state after Invoke/Resume/Continue.
type Result struct {
	Thread  string          `json:"thread"`
	Status  Status          `json:"status"`
	Message *schema.Message `json:"message,omitempty"`
	// Usage is provider-reported model usage produced by this invocation.
	// Memoized replay does not count again.
	Usage *schema.Usage `json:"usage,omitempty"`
	// Messages is the model-visible conversation after this invocation.
	Messages []schema.Message  `json:"messages,omitempty"`
	Pending  []durable.Pending `json:"pending,omitempty"`
	Output   json.RawMessage   `json:"output,omitempty"`
}

// Invoke starts a thread or continues one waiting for input. On an existing
// input wait, in.Messages are written as that wait's answer; otherwise they
// are rejected because input in the middle of a turn is steering, not a new
// turn. When execution fails after the thread is known, Result still carries
// its Thread so the caller can recover it later.
func (a *Agent) Invoke(ctx context.Context, thread string, in Input) (*Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var err error
	thread, err = a.ensureThread(ctx, thread)
	if err != nil {
		return nil, err
	}
	exists := true
	if _, err := a.store.Stat(ctx, thread); err != nil {
		if errors.Is(err, log.ErrNotFound) {
			exists = false
		} else {
			return nil, err
		}
	}
	var keyed keyedInputState
	if exists && len(in.Messages) > 0 && in.Key != "" {
		var err error
		keyed, err = a.keyedInputState(ctx, thread, in.Key)
		if err != nil {
			return nil, err
		}
		if keyed.committed {
			in.Messages = nil
			in.Entries = nil
		}
	}
	if exists && len(in.Messages) > 0 {
		for {
			key, waiting, fresh, err := a.inputWait(ctx, thread)
			if err != nil {
				return nil, err
			}
			if waiting {
				if in.Key != "" {
					keyed, err = a.keyedInputState(ctx, thread, in.Key)
					if err != nil {
						return nil, err
					}
					if keyed.committed {
						in.Messages = nil
						in.Entries = nil
						break
					}
				}
				if err := durable.Resume(ctx, a.store, thread, map[string]any{key: inputPayload{Key: in.Key, Messages: in.Messages, Entries: in.Entries}}); err != nil {
					return nil, err
				}
				in.Messages = nil
				in.Entries = nil
				break
			}
			if fresh {
				// The first input step never committed (for example because the
				// process crashed before its batch). It is still the initial input.
				break
			}
			conflict := schema.Errorf(schema.CodeStateConflict, "agent thread %s is not waiting for input", thread)
			h, err := a.store.Open(ctx, thread, log.ReadWrite)
			if err != nil {
				if errors.Is(err, log.ErrAlreadyOwned) {
					if a.cfg.Multitask != durable.MultitaskEnqueue {
						return nil, fmt.Errorf("%w: %v", durable.ErrThreadBusy, conflict)
					}
					t := time.NewTimer(25 * time.Millisecond)
					select {
					case <-ctx.Done():
						t.Stop()
						return nil, ctx.Err()
					case <-t.C:
					}
					continue
				}
				return nil, err
			}
			if err := h.Close(); err != nil {
				return nil, err
			}
			return nil, conflict
		}
	}
	ctx = context.WithValue(ctx, threadContextKey{}, thread)
	ctx = context.WithValue(ctx, runtimeContextKey{}, Runtime{Agent: a.cfg.Name, Thread: thread, Workdir: a.cfg.Workdir, Store: a.cfg.KV, Model: a.cfg.Model.Info().Provider + ":" + a.cfg.Model.Info().Model})
	ctx = context.WithValue(ctx, eventContextKey{}, eventSink{agent: a, thread: thread})
	ctx, usage := contextWithInvocationUsage(ctx)
	replay := keyed.doneEntry != ""
	attrs := map[string]any{}
	if replay {
		attrs["replay"] = true
	}
	var callbackInput any
	if len(a.cfg.Callbacks.Handlers) != 0 {
		callbackInput = callbackCopy(in)
	}
	ctx, runInfo := a.callbackStart(ctx, KindAgent, a.cfg.Name, thread, "input", callbackInput, attrs)
	if len(runInfo.Path) != 0 {
		ctx = context.WithValue(ctx, callbackPathKey{}, append([]string(nil), runInfo.Path...))
	}
	run, err := durable.Run(ctx, a.store, thread, func(c durable.Ctx) (struct{}, error) {
		return struct{}{}, a.loop(c, thread, in)
	}, a.runOptions()...)
	if err != nil {
		out := &Result{Thread: thread, Usage: usage.snapshot()}
		a.callbackError(ctx, runInfo, err)
		return out, err
	}
	if keyed.doneEntry != "" {
		res, err := a.resultAt(ctx, run.Thread, keyed.doneEntry)
		if res != nil {
			res.Usage = usage.snapshot()
		}
		if err != nil {
			a.callbackError(ctx, runInfo, err)
		} else {
			var out any
			if len(a.cfg.Callbacks.Handlers) != 0 {
				out = callbackCopy(res)
			}
			a.callbackEnd(ctx, runInfo, out)
		}
		return res, err
	}
	res, err := a.result(ctx, run.Thread, run.Status, run.Pending)
	if res != nil {
		res.Usage = usage.snapshot()
	}
	if err != nil {
		a.callbackError(ctx, runInfo, err)
	} else {
		var out any
		if len(a.cfg.Callbacks.Handlers) != 0 {
			out = callbackCopy(res)
		}
		a.callbackEnd(ctx, runInfo, out)
	}
	return res, err
}

// Run starts a new thread with one text prompt.
func (a *Agent) Run(ctx context.Context, prompt string) (*Result, error) {
	return a.Invoke(ctx, "", Prompt(prompt))
}

// Continue continues a paused thread whose answers are already in the log.
func (a *Agent) Continue(ctx context.Context, thread string) (*Result, error) {
	return a.Invoke(ctx, thread, Input{})
}

// Resume writes external answers and continues the thread. Agent-owned
// boolean and input answers are validated before they become immutable log
// entries.
func (a *Agent) Resume(ctx context.Context, thread string, answers map[string]any) (*Result, error) {
	if err := ValidateResumeAnswers(answers); err != nil {
		return nil, err
	}
	if err := durable.Resume(ctx, a.store, thread, answers); err != nil {
		return nil, err
	}
	return a.Continue(ctx, thread)
}

// ValidateResumeAnswers checks agent-owned answer shapes before they become
// immutable log entries. Service layers use this at queue admission time so a
// malformed boolean or input answer is rejected synchronously instead of being
// durably queued only to fail when a worker executes it.
func ValidateResumeAnswers(answers map[string]any) error {
	for key, answer := range answers {
		if err := validateAnswer(key, answer); err != nil {
			return err
		}
	}
	return nil
}

func validateAnswer(key string, answer any) error {
	raw, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	switch {
	case strings.HasPrefix(key, inputPrefix):
		var v []schema.Message
		if err := json.Unmarshal(raw, &v); err != nil {
			return schema.Errorf(schema.CodeInvalidInput, "agent input answer %q: %v", key, err)
		}
	case strings.HasPrefix(key, "agent/approval/"), strings.HasPrefix(key, "agent/turn-limit/"):
		if _, ok := answer.(bool); !ok {
			return schema.Errorf(schema.CodeInvalidInput, "agent boolean answer %q has type %T", key, answer)
		}
	}
	return nil
}

// Reconcile writes an outcome-unknown verdict and continues the thread.
func (a *Agent) Reconcile(ctx context.Context, thread, key string, v durable.Verdict) (*Result, error) {
	if r, ok := v.Result.(tool.Result); ok {
		if entries, err := a.Entries(ctx, thread); err == nil {
			for _, e := range entries {
				if !log.Effect.Is(e) {
					continue
				}
				data, err := log.Effect.Decode(e)
				if err != nil || data.Key != key || data.Phase != log.EffectPhaseStarted {
					continue
				}
				var info struct {
					Tool string `json:"tool"`
				}
				if json.Unmarshal(data.Info, &info) == nil && info.Tool != "" {
					v.Result = ToolOutcome{Result: r}
				}
				break
			}
		}
	}
	if err := durable.Reconcile(ctx, a.store, thread, key, v); err != nil {
		return nil, err
	}
	return a.Continue(ctx, thread)
}

// View loads the model-visible projection of thread.
func (a *Agent) View(ctx context.Context, thread string) (log.View, error) {
	h, err := a.store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return log.View{}, err
	}
	defer h.Close()
	return log.Load(ctx, h)
}

func (a *Agent) ensureThread(ctx context.Context, thread string) (string, error) {
	meta := map[string]string{"thread": thread, "agent": a.cfg.Name}
	if a.cfg.Workdir != "" {
		meta["workdir"] = a.cfg.Workdir
	}
	h, err := a.store.Create(ctx, log.Header{ID: thread, Meta: meta})
	if errors.Is(err, log.ErrExists) {
		return thread, nil
	}
	if err != nil {
		return "", err
	}
	thread = h.Header().ID
	if err := h.Close(); err != nil {
		return "", err
	}
	return thread, nil
}

func (a *Agent) runOptions() []durable.RunOption {
	d := a.cfg.Durability
	if d == "" {
		d = durable.DurabilitySync
	}
	snap := a.cfg.SnapshotEvery
	if snap == 0 {
		snap = 16
	}
	return []durable.RunOption{
		durable.WithDurability(d),
		durable.WithMultitask(a.cfg.Multitask),
		durable.WithMaxConcurrency(a.cfg.MaxParallelTools),
		durable.WithSnapshotEvery(snap),
		durable.WithCallbacks(a.cfg.Callbacks.Handlers...),
	}
}

type threadContextKey struct{}
type runtimeContextKey struct{}
type branchContextKey struct{}

// originalToolInputKey carries the model-requested input only across the
// in-memory middleware chain. executeTool compares it with the post-middleware
// input before the inner durable execution operation is memoized, which is
// early enough to avoid journaling a second copy of large unchanged payloads.
type originalToolInputKey struct{}
type invocationUsageKey struct{}

// contextWithStreamInvocationUsage installs an unbound accumulator for the
// one invocation a Stream is about to start. Stream needs access to that same
// cell when caller cancellation makes it return before Invoke has finished
// unwinding. The cell starts unbound so Invoke can claim it; installing an
// already-bound cell would make Invoke allocate a different cell and recreate
// the cancellation accounting gap this mechanism exists to close.
func contextWithStreamInvocationUsage(ctx context.Context) (context.Context, *invocationUsage) {
	usage := new(invocationUsage)
	return context.WithValue(ctx, invocationUsageKey{}, usage), usage
}

// contextWithInvocationUsage binds the accumulator for one Invoke call. It
// reuses only an unbound cell installed by Stream. Nested agent invocations
// inherit the parent context through tool execution, but they are separate
// invocations and therefore allocate independent accumulators; delegating
// tools that want a rollup must explicitly call ReportUsage.
func contextWithInvocationUsage(ctx context.Context) (context.Context, *invocationUsage) {
	if usage, ok := ctx.Value(invocationUsageKey{}).(*invocationUsage); ok && usage.bound.CompareAndSwap(false, true) {
		return ctx, usage
	}
	usage := new(invocationUsage)
	usage.bound.Store(true)
	return context.WithValue(ctx, invocationUsageKey{}, usage), usage
}

type invocationUsage struct {
	mu    sync.Mutex
	total *schema.Usage
	// bound records whether an Invoke call has claimed this accumulator. Only
	// the stream-owned cell created for one invocation may transition from
	// unbound to bound; accumulators created inside Invoke start bound so a
	// nested child cannot claim the parent's counter through context inheritance.
	bound atomic.Bool
}

func (u *invocationUsage) add(usage *schema.Usage) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.total == nil {
		u.total = &schema.Usage{Known: true}
	}
	u.total.Add(usage)
}

// ReportUsage adds provider-reported usage from an auxiliary model call made
// inside this invocation. Memoized durable replay does not execute the caller,
// so reported usage is not counted twice. Callers that need durable usage
// telemetry write a log usage entry with the operation that produced it.
func ReportUsage(ctx context.Context, usage *schema.Usage) {
	if u, ok := ctx.Value(invocationUsageKey{}).(*invocationUsage); ok {
		u.add(usage)
	}
}

func (u *invocationUsage) snapshot() *schema.Usage {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.total == nil {
		return nil
	}
	cp := *u.total
	return &cp
}

func inputKey(n int) string { return fmt.Sprintf("%s%d", inputPrefix, n) }

func turnLimitKey(input, n int) string { return fmt.Sprintf("agent/turn-limit/%d/%d", input, n) }

var errMaxTurns = errors.New("agent: max turns exceeded")

func (a *Agent) loop(c durable.Ctx, thread string, in Input) error {
	c = c.WithValue(toolflow.Journaled{}, durable.Version(c, toolflow.ChangeID, 1, 2) == 2)
	payload := inputPayload{Key: in.Key, Messages: append([]schema.Message(nil), in.Messages...), Entries: append([]log.Entry(nil), in.Entries...)}
	toolSeq := 0
	for inputNo := 0; ; inputNo++ {
		if err := a.appendInput(c, payload.Messages, inputNo == 0, payload.Key, inputNo, payload.Entries); err != nil {
			return err
		}
		maxTurns, err := durable.Step(c, "max-turns", func(context.Context) (int, error) {
			return a.cfg.MaxTurns, nil
		})
		if err != nil {
			return err
		}
		for limit := 0; ; limit++ {
			err := a.turns(c, thread, &toolSeq, maxTurns)
			if err == nil {
				break
			}
			if !errors.Is(err, errMaxTurns) {
				return err
			}
			again, err := durable.Await[bool](c, turnLimitKey(inputNo, limit), TurnLimitPrompt{MaxTurns: maxTurns})
			if err != nil {
				return err
			}
			if !again {
				break
			}
		}
		payload, err = durable.Await[inputPayload](c, inputKey(inputNo), map[string]string{"kind": "agent_input"})
		if err != nil {
			return err
		}
	}
}

func messageEntry(m schema.Message) (log.Entry, error) {
	if m.ID == "" {
		m.ID = id.New("msg")
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC()
	}
	return log.Message.New(m)
}

func (a *Agent) appendInput(c durable.Ctx, msgs []schema.Message, initial bool, key string, inputNo int, extra []log.Entry) error {
	in := Input{Messages: append([]schema.Message(nil), msgs...), Entries: append([]log.Entry(nil), extra...)}
	_, err := durable.StepEntries(c, "input", func(ctx context.Context) (int, []log.Entry, error) {
		var err error
		for _, mw := range a.mws {
			p, ok := mw.(InputProcessor)
			if !ok {
				continue
			}
			in, err = p.ProcessInput(ctx, in)
			if err != nil {
				return 0, nil, err
			}
		}
		msgs, extra = in.Messages, in.Entries
		entries := make([]log.Entry, 0, len(msgs)+2)
		if initial {
			if sys, err := a.initialSystemEntry(); err != nil {
				return 0, nil, err
			} else if sys.Type != "" {
				entries = append(entries, sys)
			}
			info := a.cfg.Model.Info()
			modelID := info.Provider + ":" + info.Model
			if modelID == ":" {
				modelID = "unknown"
			}
			settings, _ := json.Marshal(modelSettings{MaxOutputTokens: a.cfg.MaxOutputTokens, Temperature: a.cfg.Temperature, TopP: a.cfg.TopP, Stop: a.cfg.Stop, Thinking: a.cfg.Thinking, Options: a.cfg.Options})
			if me, err := log.Model.New(log.ModelChange{Model: modelID, Settings: settings}); err != nil {
				return 0, nil, err
			} else {
				entries = append(entries, me)
			}
		}
		for _, m := range msgs {
			if m.Role == "" {
				m.Role = schema.RoleUser
			}
			e, err := messageEntry(m)
			if err != nil {
				return 0, nil, err
			}
			entries = append(entries, e)
		}
		for _, e := range extra {
			e.Data = append(json.RawMessage(nil), e.Data...)
			entries = append(entries, e)
		}
		if key != "" {
			entries = append(entries, inputReceipt.MustNew(inputReceiptData{Key: key, Input: inputNo}))
		}
		return len(msgs), entries, nil
	})
	return err
}

type modelSettings struct {
	MaxOutputTokens int                        `json:"max_output_tokens,omitempty"`
	Temperature     *float64                   `json:"temperature,omitempty"`
	TopP            *float64                   `json:"top_p,omitempty"`
	Stop            []string                   `json:"stop,omitempty"`
	Thinking        *model.Thinking            `json:"thinking,omitempty"`
	Options         map[string]json.RawMessage `json:"options,omitempty"`
}

// InitialEntries returns the system and model entries this agent writes at
// the start of a new thread. Control-plane routers use them when a durable
// handoff switches an existing thread to another agent.
func (a *Agent) InitialEntries() ([]log.Entry, error) {
	var entries []log.Entry
	if sys, err := a.initialSystemEntry(); err != nil {
		return nil, err
	} else if sys.Type != "" {
		entries = append(entries, sys)
	}
	info := a.cfg.Model.Info()
	modelID := info.Provider + ":" + info.Model
	if modelID == ":" {
		modelID = "unknown"
	}
	settings, _ := json.Marshal(modelSettings{MaxOutputTokens: a.cfg.MaxOutputTokens, Temperature: a.cfg.Temperature, TopP: a.cfg.TopP, Stop: a.cfg.Stop, Thinking: a.cfg.Thinking, Options: a.cfg.Options})
	me, err := log.Model.New(log.ModelChange{Model: modelID, Settings: settings})
	if err != nil {
		return nil, err
	}
	return append(entries, me), nil
}

func (a *Agent) initialSystemEntry() (log.Entry, error) {
	patch := log.SystemPatch{Reset: true}
	if a.cfg.SystemPrompt != "" {
		patch.Sections = append(patch.Sections, log.SectionPatch{Name: "instructions", Text: &a.cfg.SystemPrompt})
	}
	if a.cfg.Output != nil {
		text := outputInstruction(a.cfg.Output.Name, a.nativeOutput)
		patch.Sections = append(patch.Sections, log.SectionPatch{Name: "structured_output", Text: &text})
	}
	defs := a.registry.Defs()
	patch.ToolsAdded = defs
	if len(patch.Sections) == 0 && len(patch.ToolsAdded) == 0 {
		return log.Entry{}, nil
	}
	return log.System.New(patch)
}

func (a *Agent) turns(c durable.Ctx, thread string, toolSeq *int, maxTurns int) error {
	for turn := 0; ; turn++ {
		if turn >= maxTurns {
			return errMaxTurns
		}
		resp, err := a.modelStep(c, thread)
		if err != nil {
			return err
		}
		calls := resp.ToolCalls()
		if err := validateToolCalls(calls); err != nil {
			return err
		}
		if resp.End {
			return nil
		}
		if len(calls) == 0 {
			if resp.End || !resp.Retry {
				return nil
			}
			continue
		}
		outputIndex := -1
		if a.cfg.Output != nil && len(calls) == 1 && calls[0].Name == a.cfg.Output.Name {
			outputIndex = 0
		}
		branch, err := a.toolBranchSnapshot(c, thread, resp.Message)
		if err != nil {
			return err
		}
		futs := make([]durable.Future[ToolOutcome], len(calls))
		for i, call := range calls {
			i, call := i, call
			call.Sequence = *toolSeq
			*toolSeq++
			futs[i] = durable.Go(c, "tool", func(c durable.Ctx) (ToolOutcome, error) {
				if a.cfg.Output != nil && call.Name == a.cfg.Output.Name && outputIndex != i {
					return ToolOutcome{Result: tool.TextResult("error: call the structured output tool exactly once, alone in a reply", true)}, nil
				}
				return a.toolChain(c.WithValue(branchContextKey{}, branch), thread, &call)
			})
		}
		results := make([]ToolOutcome, len(futs))
		for i := range futs {
			results[i], err = futs[i].Wait()
			if err != nil {
				return err
			}
		}
		var out json.RawMessage
		if outputIndex >= 0 && !results[outputIndex].Result.IsError {
			out = append(json.RawMessage(nil), calls[outputIndex].Input...)
		}
		handoff, err := a.appendToolResults(c, calls, results, out)
		if err != nil {
			return err
		}
		if len(out) != 0 || handoff {
			return nil
		}
	}
}

func validateToolCalls(calls []ToolCall) error {
	seen := map[string]bool{}
	for _, call := range calls {
		if call.ID == "" {
			return schema.Errorf(schema.CodeInvalidOutput, "model requested tool %s without a call id", call.Name)
		}
		if seen[call.ID] {
			return schema.Errorf(schema.CodeInvalidOutput, "model repeated tool call id %s", call.ID)
		}
		seen[call.ID] = true
	}
	return nil
}

func (a *Agent) modelStep(c durable.Ctx, thread string) (*ModelResponse, error) {
	return durable.StepEntries(c, "model", func(ctx context.Context) (*ModelResponse, []log.Entry, error) {
		req, inboxEntries, branch, err := a.buildRequest(ctx, thread)
		if err != nil {
			return nil, nil, err
		}
		ctx = context.WithValue(ctx, branchContextKey{}, branch)
		ctx, _ = withModelStreamState(ctx)
		modelName := a.cfg.Model.Info().Provider + ":" + a.cfg.Model.Info().Model
		var modelInput any
		if len(a.cfg.Callbacks.Handlers) != 0 {
			modelInput = callbackCopy(*req)
		}
		ctx, modelInfo := a.callbackStart(ctx, KindModel, modelName, thread, "model", modelInput, nil)
		ctx = context.WithValue(ctx, modelCallbackKey{}, modelInfo)
		var resp *ModelResponse
		var callErr error
		func() {
			defer func() {
				if p := recover(); p != nil {
					var perr error
					if durable.IsPause(p) {
						perr = errModelPaused
					} else if err, ok := p.(error); ok {
						perr = err
					} else {
						perr = &durable.PanicError{Value: p}
					}
					a.callbackError(ctx, modelInfo, perr)
					panic(p)
				}
			}()
			resp, callErr = a.modelChain(ctx, req)
		}()
		err = callErr
		if err != nil {
			a.callbackError(ctx, modelInfo, err)
			if schema.IsRetryable(err) {
				return nil, nil, durable.System(err)
			}
			return nil, nil, err
		}
		if resp == nil {
			err := errors.New("agent: model chain returned nil response")
			a.callbackError(ctx, modelInfo, err)
			return nil, nil, err
		}
		if len(a.cfg.Callbacks.Handlers) != 0 {
			a.callbackEnd(ctx, modelInfo, callbackCopy(*resp))
		} else {
			a.callbackEnd(ctx, modelInfo, nil)
		}
		if schema.MessagesUntrusted(req.Messages) {
			resp.Message.Content = schema.TaintBlocks(resp.Message.Content, schema.TaintUntrusted)
		}
		entries := append([]log.Entry(nil), inboxEntries...)
		entries = append(entries, resp.Entries...)
		ReportUsage(ctx, resp.Message.Usage)
		if a.cfg.RequestLog {
			x, err := modelExchangeEntry.New(ModelExchange{Request: *req, Response: &resp.Message})
			if err != nil {
				return nil, nil, err
			}
			entries = append(entries, x)
		}
		// BuildView treats a repeated message ID as an intentional edit.
		// Provider IDs can be reused across completions. Keep the wire ID
		// in the exchange above, but never let a new reply replace a user
		// message or orphan the tool results of an earlier assistant reply.
		if resp.Message.ID != "" {
			for _, previous := range req.Messages {
				if previous.ID == resp.Message.ID {
					local := *resp
					local.Message.ID = id.New("msg")
					resp = &local
					break
				}
			}
		}
		e, err := messageEntry(resp.Message)
		if err != nil {
			return nil, nil, err
		}
		entries = append(entries, e)
		if a.cfg.Output != nil && len(resp.ToolCalls()) == 0 {
			raw, jerr := JSONAnswer(schema.Text(resp.Message.Content), a.cfg.Output.Schema)
			if jerr != nil {
				reminder, err := messageEntry(outputReminder(a.nativeOutput, a.cfg.Output.Name))
				if err != nil {
					return nil, nil, err
				}
				entries = append(entries, reminder)
				resp.Retry = true
				resp.End = false
			} else {
				e, err := outputEntry.New(outputData{Value: raw})
				if err != nil {
					return nil, nil, err
				}
				entries = append(entries, e)
				resp.End = true
				resp.Retry = false
			}
		}
		return resp, entries, nil
	})
}

func (a *Agent) branchSnapshot(ctx context.Context, thread string) (branchRuntime, error) {
	// The durable execution owns the write lease, so this read-only handle is
	// a consistent view of everything committed before the current step.
	h, err := a.store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return branchRuntime{}, err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return branchRuntime{}, err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return branchRuntime{}, err
	}
	v, err := log.BuildView(path)
	if err != nil {
		return branchRuntime{}, err
	}
	return branchRuntime{entries: path, view: v}, nil
}

// toolBranchSnapshot reconstructs the branch as the tool tasks of one
// assistant reply see it. Replay runs against a log that may already contain
// later entries, so the snapshot is cut at the assistant message that carries
// the calls instead of reading the current leaf blindly.
func (a *Agent) toolBranchSnapshot(ctx context.Context, thread string, assistant schema.Message) (branchRuntime, error) {
	branch, err := a.branchSnapshot(ctx, thread)
	if err != nil {
		return branchRuntime{}, err
	}
	ids := map[string]bool{}
	for _, b := range assistant.Content {
		if b.Type == schema.BlockToolUse {
			ids[b.ToolCallID] = true
		}
	}
	for i := len(branch.entries) - 1; i >= 0; i-- {
		e := branch.entries[i]
		if e.Type != log.Message.Name() {
			continue
		}
		m, err := log.Message.Decode(e)
		if err != nil {
			return branchRuntime{}, err
		}
		if m.Role != schema.RoleAssistant {
			continue
		}
		matched := false
		for _, b := range m.Content {
			if b.Type == schema.BlockToolUse && ids[b.ToolCallID] {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		entries := append([]log.Entry(nil), branch.entries[:i+1]...)
		v, err := log.BuildView(entries)
		if err != nil {
			return branchRuntime{}, err
		}
		return branchRuntime{entries: entries, view: v}, nil
	}
	return branchRuntime{}, errors.New("agent: assistant tool-call message not found in thread")
}

func (a *Agent) buildRequest(ctx context.Context, thread string) (*ModelRequest, []log.Entry, branchRuntime, error) {
	branch, err := a.branchSnapshot(ctx, thread)
	if err != nil {
		return nil, nil, branchRuntime{}, err
	}
	path, v := branch.entries, branch.view
	// Only the owner of the active invocation can write this branch. Read
	// queued guidance inside the fresh model step, then commit its receipts,
	// projected user messages and reply together. Keep the prompt/runtime
	// snapshot restricted to entries that have already committed.
	pending, err := a.pollSteering(ctx, thread, path)
	if err != nil {
		return nil, nil, branchRuntime{}, durable.System(err)
	}
	copies, inboxMessages, err := drainInbox(path, pending...)
	if err != nil {
		return nil, nil, branchRuntime{}, err
	}
	inboxEntries := append(pending, copies...)
	v.Messages = append(v.Messages, inboxMessages...)
	system := v.System.Prompt()
	if system == "" {
		system = a.cfg.SystemPrompt
	}
	sections := make([]string, 0, len(a.mws)+1)
	if system != "" {
		sections = append(sections, system)
	}
	for _, mw := range a.mws {
		if p, ok := mw.(PromptProvider); ok {
			if text := strings.TrimSpace(p.Prompt(PromptContext{Context: ctx, Thread: thread, View: v, Entries: path})); text != "" {
				sections = append(sections, text)
			}
		}
	}
	defs := v.System.Tools
	if len(defs) == 0 {
		defs = a.registry.Defs()
	}
	req := &model.Request{
		System:          strings.Join(sections, "\n\n"),
		Messages:        append([]schema.Message(nil), v.Messages...),
		Tools:           defs,
		MaxOutputTokens: a.cfg.MaxOutputTokens,
		Temperature:     a.cfg.Temperature,
		TopP:            a.cfg.TopP,
		Stop:            append([]string(nil), a.cfg.Stop...),
		Thinking:        a.cfg.Thinking,
		Options:         a.cfg.Options,
	}
	if a.nativeOutput && a.cfg.Output != nil {
		applyNativeOutput(req, a.cfg.Output)
	}
	return req, inboxEntries, branch, nil
}

func drainInbox(path []log.Entry, pending ...log.Entry) ([]log.Entry, []schema.Message, error) {
	consumed := map[string]bool{}
	var inbox []log.Entry
	for _, e := range path {
		if e.Type == inboxEntry.Name() {
			inbox = append(inbox, e)
			continue
		}
		if e.Type != log.Message.Name() {
			continue
		}
		m, err := log.Message.Decode(e)
		if err != nil {
			return nil, nil, err
		}
		if source, ok := id.InboxSourceID(m.ID); ok {
			consumed[source] = true
		}
	}
	var entries []log.Entry
	var messages []schema.Message
	for _, e := range append(inbox, pending...) {
		if consumed[e.ID] {
			continue
		}
		m, err := inboxEntry.Decode(e)
		if err != nil {
			return nil, nil, err
		}
		m.ID = id.InboxMessageID(e.ID)
		if m.Role == "" {
			m.Role = schema.RoleUser
		}
		e, err := messageEntry(m)
		if err != nil {
			return nil, nil, err
		}
		entries = append(entries, e)
		messages = append(messages, m)
	}
	return entries, messages, nil
}

func (a *Agent) modelChain(ctx context.Context, req *ModelRequest) (*ModelResponse, error) {
	h := ModelHandler(a.callModel)
	for i := len(a.mws) - 1; i >= 0; i-- {
		if w, ok := a.mws[i].(ModelWrapper); ok {
			h = w.WrapModel(h)
		}
	}
	return h(ctx, req)
}

func (a *Agent) callModel(ctx context.Context, req *ModelRequest) (*ModelResponse, error) {
	s, err := a.cfg.Model.Stream(ctx, req)
	if err != nil {
		return nil, err
	}
	msg, err := model.Collect(s, func(ev model.StreamEvent) { a.publishModelDelta(ctx, ev) })
	if err != nil {
		return nil, err
	}
	info := a.cfg.Model.Info()
	if msg.Provider == "" {
		msg.Provider = info.Provider
	}
	if msg.Model == "" {
		msg.Model = info.Model
	}
	if len((&ModelResponse{Message: *msg}).ToolCalls()) != 0 && msg.StopReason != schema.StopToolUse {
		return nil, schema.Errorf(schema.CodeProviderUnavailable, "model returned tool calls with stop reason %q", msg.StopReason)
	}
	return &ModelResponse{Message: *msg, End: msg.StopReason != schema.StopToolUse}, nil
}

func (a *Agent) toolChain(c durable.Ctx, thread string, call *ToolCall) (ToolOutcome, error) {
	journaled, _ := c.Value(toolflow.Journaled{}).(bool)
	if !journaled {
		return a.runToolChain(c, thread, call, true, true)
	}
	start := false
	if _, err := durable.Step(c, "tool-start", func(context.Context) (bool, error) {
		start = true
		return true, nil
	}); err != nil {
		return ToolOutcome{}, err
	}
	started := time.Now()
	finish := false
	out, err := durable.Step(c, "tool-outcome", func(ctx context.Context) (ToolOutcome, error) {
		dc, _ := durable.FromContext(ctx)
		out, err := a.runToolChain(dc, thread, call, start, false)
		finish = err == nil
		return out, err
	})
	if err == nil && finish {
		a.publishTool(c, EventToolResult, call, out, time.Since(started))
	}
	return out, err
}

func (a *Agent) runToolChain(c durable.Ctx, thread string, call *ToolCall, start, finish bool) (ToolOutcome, error) {
	if call.Tool == nil {
		if t, ok := a.registry.Get(call.Name); ok {
			cp := *call
			cp.Tool = t
			call = &cp
		}
	}
	if start {
		a.publishTool(c, EventToolStart, call, ToolOutcome{}, 0)
	}
	started := time.Now()
	h := ToolHandler(func(c durable.Ctx, call *ToolCall) (ToolOutcome, error) {
		return a.executeTool(c, thread, call)
	})
	for i := len(a.mws) - 1; i >= 0; i-- {
		if w, ok := a.mws[i].(ToolWrapper); ok {
			h = w.WrapTool(h)
		}
	}
	cp := *call
	originalInput := append(json.RawMessage(nil), call.Input...)
	out, err := h(c.WithValue(originalToolInputKey{}, originalInput), &cp)
	if finish && err == nil {
		a.publishTool(c, EventToolResult, call, out, time.Since(started))
	}
	return out, err
}

func (a *Agent) publishTool(ctx context.Context, kind EventKind, call *ToolCall, out ToolOutcome, d time.Duration) {
	ev := &ToolEvent{ID: call.ID, Name: call.Name, Input: secretflow.RedactJSON(ctx, call.Input), Duration: d}
	if kind == EventToolResult {
		ev.IsError = out.Result.IsError
		for _, b := range out.Result.Content {
			if b.Type == schema.BlockText && b.Text != "" {
				if ev.Output != "" {
					ev.Output += "\n"
				}
				ev.Output += b.Text
			}
		}
	}
	thread, _ := ctx.Value(threadContextKey{}).(string)
	if thread == "" {
		return
	}
	a.events.publish(thread, Event{Kind: kind, Agent: a.cfg.Name, Tool: ev})
}

func (a *Agent) executeTool(c durable.Ctx, thread string, call *ToolCall) (ToolOutcome, error) {
	t := call.Tool
	if t == nil {
		var ok bool
		t, ok = a.registry.Get(call.Name)
		if !ok {
			return ToolOutcome{Result: tool.TextResult("unknown tool "+call.Name, true)}, nil
		}
	}
	spec := t.Spec()
	if call.EgressSet {
		spec.Egress = call.Egress
	}
	if call.BlockSensitiveURLSet {
		spec.BlockSensitiveURL = call.BlockSensitiveURL
	}
	baseSecrets := secretflow.References(c)
	secrets := append([]vault.Reference(nil), baseSecrets...)
	input := append(json.RawMessage(nil), call.Input...)
	prepare := func(ctx context.Context) error {
		if a.cfg.Vault == nil || spec.PreserveSecretTemplates {
			return nil
		}
		resolveCtx, cancel := toolContext(ctx, spec)
		defer cancel()
		substituted, refs, err := vault.Substitute(resolveCtx, a.cfg.Vault, input)
		if err != nil {
			return durable.System(err)
		}
		if err := resolveCtx.Err(); err != nil {
			return durable.System(err)
		}
		input = substituted
		secrets = append(append([]vault.Reference(nil), baseSecrets...), refs...)
		return nil
	}
	if len(baseSecrets) != 0 {
		c = c.WithValue(secretflow.Key(), append([]vault.Reference(nil), baseSecrets...))
	}
	tc := tool.Call{
		Agent:          a.cfg.Name,
		CallID:         call.ID,
		Sequence:       call.Sequence,
		TaskID:         thread,
		RunID:          thread,
		IdempotencyKey: fmt.Sprintf("%s/%d/%s", thread, call.Sequence, call.ID),
		Input:          input,
		Workdir:        a.cfg.Workdir,
		Emit: func(eventType string, data any) {
			Emit(c, map[string]any{"type": eventType, "data": data})
		},
	}
	writes := new(entryWrites)
	c = c.WithValue(entryWritesKey{}, writes)
	var nestedSeq atomic.Int32
	run := func(ctx context.Context) (ToolOutcome, error) {
		ctx, cancel := toolContext(ctx, spec)
		defer cancel()
		tc.Input = input
		if len(secrets) != 0 {
			ctx = context.WithValue(ctx, secretflow.Key(), append([]vault.Reference(nil), secrets...))
		}
		if err := tool.Validate(spec, tc.Input); err != nil {
			msg := err.Error()
			if len(secrets) != 0 {
				msg = vault.RedactString(msg, secrets)
			}
			return ToolOutcome{Result: tool.TextResult(msg, true)}, nil
		}
		if denied := checkEgress(c, call.Name, spec, tc.Input, secrets); denied != nil {
			return ToolOutcome{Result: *denied}, nil
		}
		var toolInput any
		if len(a.cfg.Callbacks.Handlers) != 0 {
			toolInput = callbackCopy(*call)
			if tc, ok := toolInput.(ToolCall); ok {
				tc.Input = secretflow.RedactJSON(ctx, tc.Input)
				toolInput = tc
			}
		}
		ctx, callbackInfo := a.callbackStart(ctx, KindTool, call.Name, thread, "execute", toolInput, nil)
		caller := func(callCtx context.Context, inv ToolInvocation) (tool.Result, error) {
			dc, ok := durable.FromContext(callCtx)
			if !ok {
				return tool.Result{}, errors.New("agent: nested tool call outside durable execution")
			}
			if refs, ok := callCtx.Value(secretflow.Key()).([]vault.Reference); ok && len(refs) != 0 {
				dc = dc.WithValue(secretflow.Key(), append([]vault.Reference(nil), refs...))
			}
			nt, ok := a.registry.Get(inv.Name)
			if !ok {
				return tool.Result{}, fmt.Errorf("unknown tool %s", inv.Name)
			}
			id := inv.ID
			if id == "" {
				id = fmt.Sprintf("%s-j%d", tc.CallID, nestedSeq.Add(1))
			}
			nested := &ToolCall{ID: id, Name: inv.Name, Input: append(json.RawMessage(nil), inv.Input...), Tool: nt}
			out, err := a.toolChain(dc, thread, nested)
			if err != nil {
				return tool.Result{}, err
			}
			if len(out.Entries) != 0 {
				if err := WriteEntries(callCtx, out.Entries...); err != nil {
					return tool.Result{}, err
				}
			}
			return out.Result, nil
		}
		ctx = context.WithValue(ctx, nestedToolCallerKey{}, caller)
		var res tool.Result
		var err error
		func() {
			defer func() {
				if p := recover(); p != nil {
					var perr error
					if durable.IsPause(p) {
						perr = errToolPaused
					} else if err, ok := p.(error); ok {
						perr = err
					} else {
						perr = &durable.PanicError{Value: p}
					}
					a.callbackError(ctx, callbackInfo, perr)
					panic(p)
				}
			}()
			res, err = t.Execute(ctx, tc)
		}()
		if err != nil {
			systemErr := durable.IsSystemError(err)
			if len(secrets) != 0 {
				err = vault.RedactError(err, secrets)
				if systemErr {
					err = durable.System(err)
				}
			}
			a.callbackError(ctx, callbackInfo, err)
			return ToolOutcome{}, err
		}
		if len(secrets) != 0 {
			res.Content = vault.RedactBlocks(res.Content, secrets)
		}
		writes.mu.Lock()
		entries := append([]log.Entry(nil), writes.entries...)
		writes.mu.Unlock()
		if len(secrets) != 0 {
			for i := range entries {
				entries[i].Data = vault.RedactJSON(entries[i].Data, secrets)
			}
		}
		effectiveInput := append(json.RawMessage(nil), call.Input...)
		if original, ok := c.Value(originalToolInputKey{}).(json.RawMessage); ok && bytes.Equal(original, effectiveInput) {
			effectiveInput = nil
		}
		if len(effectiveInput) != 0 && len(secrets) != 0 {
			// Nested tools can receive an already-resolved secret from their parent.
			// Result content and middleware entries were redacted above for the same
			// reason; the provenance copy must never become a second plaintext copy
			// of that secret in the durable log.
			effectiveInput = vault.RedactJSON(effectiveInput, secrets)
		}
		out := ToolOutcome{Result: res, Entries: entries, EffectiveInput: effectiveInput}
		if len(a.cfg.Callbacks.Handlers) != 0 {
			a.callbackEnd(ctx, callbackInfo, callbackCopy(out))
		} else {
			a.callbackEnd(ctx, callbackInfo, nil)
		}
		return out, nil
	}
	info := map[string]any{"tool": call.Name, "call_id": call.ID}
	if spec.Idempotent {
		return durable.Step(c, "execute", run, durable.StepPrepare(prepare))
	}
	return durable.Effect(c, "execute", info, run, durable.EffectPrepare(prepare))
}

func checkEgress(ctx context.Context, toolName string, spec tool.Spec, input json.RawMessage, secrets []vault.Reference) *tool.Result {
	urls, method := egressscan.Scan(input)
	if len(urls) == 0 {
		return nil
	}
	tainted := branchTainted(ctx)
	for _, raw := range urls {
		u, err := url.Parse(raw)
		if err != nil || u == nil {
			if spec.Egress != nil || (spec.BlockSensitiveURL && tainted) {
				res := egressDeniedResult(toolName, "invalid URL")
				return &res
			}
			continue
		}
		if spec.Egress != nil && !spec.Egress.Allows(method, u) {
			res := egressDeniedResult(toolName, "outside the tool egress allowlist")
			return &res
		}
		if spec.BlockSensitiveURL && tainted && (egressscan.Sensitive(raw) || containsSecret(raw, secrets)) {
			res := egressDeniedResult(toolName, "high-entropy or credential-like URL text in tainted context")
			return &res
		}
	}
	return nil
}

func containsSecret(raw string, secrets []vault.Reference) bool {
	for _, sec := range secrets {
		if sec.Value != "" && strings.Contains(raw, sec.Value) {
			return true
		}
	}
	return false
}

func egressDeniedResult(toolName, why string) tool.Result {
	return tool.TextResult("egress denied for "+toolName+" ("+why+"): <url withheld>", true)
}

func branchTainted(ctx context.Context) bool {
	rt := RuntimeOf(ctx)
	if rt == nil {
		return false
	}
	for _, e := range rt.Entries {
		switch {
		case log.Message.Is(e):
			m, err := log.Message.Decode(e)
			if err == nil && schema.HasUntrusted(m.Content) {
				return true
			}
		case log.Injected.Is(e):
			m, err := log.Injected.Decode(e)
			if err == nil && schema.HasUntrusted(m.Message.Content) {
				return true
			}
		case log.ContextEdit.Is(e):
			d, err := log.ContextEdit.Decode(e)
			if err == nil && schema.HasUntrusted(d.Content) {
				return true
			}
		case log.Compaction.Is(e):
			d, err := log.Compaction.Decode(e)
			if err == nil && d.Taint == schema.TaintUntrusted {
				return true
			}
		}
	}
	return false
}

const defaultToolTimeout = 120 * time.Second

func toolContext(ctx context.Context, spec tool.Spec) (context.Context, context.CancelFunc) {
	d := spec.Timeout
	switch {
	case d == tool.NoTimeout:
		return ctx, func() {}
	case d <= 0:
		d = defaultToolTimeout
	}
	return context.WithTimeout(ctx, d)
}

func (a *Agent) appendToolResults(c durable.Ctx, calls []ToolCall, results []ToolOutcome, output json.RawMessage) (bool, error) {
	v, err := durable.StepEntries(c, "tool-results", func(context.Context) (int, []log.Entry, error) {
		blocks := make([]schema.Block, 0, len(calls))
		for i, call := range calls {
			// EffectiveInput normally stays empty because most middleware approve a
			// call unchanged. Approval edit flows are the important exception: the
			// assistant's tool_use must remain the model's original request, while
			// this result-side copy is the exact replacement input that reached the
			// execution boundary. Keeping them separate prevents audits from
			// crediting broad or dangerous arguments that were never run.
			effective := results[i].EffectiveInput
			if bytes.Equal(effective, call.Input) {
				effective = nil
			}
			blocks = append(blocks, schema.Block{
				Type:       schema.BlockToolResult,
				ToolCallID: call.ID,
				ToolName:   call.Name,
				Input:      append(json.RawMessage(nil), effective...),
				IsError:    results[i].Result.IsError,
				Source:     results[i].ResultSource,
				Taint:      schema.TaintUntrusted,
				Content:    schema.TaintBlocks(results[i].Result.Content, schema.TaintUntrusted),
			})
		}
		e, err := messageEntry(schema.Message{Role: schema.RoleUser, Content: blocks})
		if err != nil {
			return 0, nil, err
		}
		entries := make([]log.Entry, 0, len(results)+1)
		for _, res := range results {
			entries = append(entries, res.Entries...)
		}
		entries = append(entries, e)
		if len(output) != 0 {
			e, err := outputEntry.New(outputData{Value: output})
			if err != nil {
				return 0, nil, err
			}
			entries = append(entries, e)
		}
		end := 0
		for _, res := range results {
			if res.Result.EndTurn {
				end = 1
				break
			}
		}
		// Bit 30 carries the control-transfer flag while keeping the numeric
		// result shape compatible with threads recorded before EndTurn existed.
		return len(calls) + end<<30, entries, nil
	})
	return v&(1<<30) != 0, err
}

// Entries returns the active branch path (root first). Entries are immutable
// log records; callers must not modify their Data.
func (a *Agent) Entries(ctx context.Context, thread string) ([]log.Entry, error) {
	h, err := a.store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return nil, err
	}
	return log.Path(all, h.Leaf())
}

func (a *Agent) result(ctx context.Context, thread string, st durable.Status, pending []durable.Pending) (*Result, error) {
	visible := make([]durable.Pending, 0, len(pending))
	for _, p := range pending {
		if !strings.HasPrefix(p.Key, inputPrefix) {
			visible = append(visible, p)
		}
	}
	res := &Result{Thread: thread, Pending: visible}
	res.Status = StatusPaused
	if st == durable.StatusOutcomeUnknown {
		res.Status = StatusOutcomeUnknown
	} else if len(pending) == 1 && strings.HasPrefix(pending[0].Key, inputPrefix) && !pending[0].Unknown {
		res.Status = StatusReady
	}
	if v, err := a.View(ctx, thread); err == nil {
		res.Messages = append([]schema.Message(nil), v.Messages...)
		for i := len(v.Messages) - 1; i >= 0; i-- {
			if v.Messages[i].Role == schema.RoleAssistant {
				m := v.Messages[i]
				res.Message = &m
				break
			}
		}
	} else if res.Status != StatusReady {
		return nil, err
	}
	if raw, err := a.latestOutput(ctx, thread); err == nil {
		res.Output = raw
	} else {
		return nil, err
	}
	return res, nil
}

func (a *Agent) latestOutput(ctx context.Context, thread string) (json.RawMessage, error) {
	h, err := a.store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return nil, err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return nil, err
	}
	for i := len(path) - 1; i >= 0; i-- {
		if path[i].Type != outputEntry.Name() {
			continue
		}
		d, err := outputEntry.Decode(path[i])
		if err != nil {
			return nil, err
		}
		return append(json.RawMessage(nil), d.Value...), nil
	}
	return nil, nil
}

// InputReady reports whether the thread has no committed execution yet or is
// waiting for its next input. It does not reserve the thread for an invocation.
func (a *Agent) InputReady(ctx context.Context, thread string) (bool, error) {
	if thread == "" {
		return true, nil
	}
	_, waiting, fresh, err := a.inputWait(ctx, thread)
	if errors.Is(err, log.ErrNotFound) {
		return true, nil
	}
	return waiting || fresh, err
}

// inputWait scans the branch for the open input await. fresh reports that no
// durable execution record has committed yet, so a crashed first invocation
// may be retried with replacement input.
func (a *Agent) inputWait(ctx context.Context, thread string) (key string, waiting, fresh bool, err error) {
	h, err := a.store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return "", false, false, err
	}
	defer h.Close()
	return scanInputWait(ctx, h)
}

type keyedInputState struct {
	committed bool
	input     int
	doneEntry string
}

func (a *Agent) keyedInputState(ctx context.Context, thread, key string) (keyedInputState, error) {
	state := keyedInputState{input: -1}
	h, err := a.store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return state, err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return state, err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return state, err
	}
	for _, e := range path {
		switch {
		case inputReceipt.Is(e):
			d, err := inputReceipt.Decode(e)
			if err != nil {
				return state, err
			}
			if d.Key == key {
				state.committed = true
				state.input = d.Input
			}
		case log.Resume.Is(e):
			d, err := log.Resume.Decode(e)
			if err != nil {
				return state, err
			}
			wait, ok := strings.CutPrefix(d.Key, inputPrefix)
			if !ok {
				continue
			}
			var p inputPayload
			if err := json.Unmarshal(d.Value, &p); err != nil {
				return state, err
			}
			if p.Key != key {
				continue
			}
			n, err := strconv.Atoi(wait)
			if err != nil {
				return state, err
			}
			state.committed = true
			if state.input < 0 {
				state.input = n + 1
			}
		}
		if state.input >= 0 && log.Await.Is(e) {
			d, err := log.Await.Decode(e)
			if err != nil {
				return state, err
			}
			if d.Key == inputKey(state.input) {
				state.doneEntry = e.ID
			}
		}
	}
	return state, nil
}

func (a *Agent) resultAt(ctx context.Context, thread, entryID string) (*Result, error) {
	h, err := a.store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		return nil, err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return nil, err
	}
	end := -1
	for i, e := range path {
		if e.ID == entryID {
			end = i + 1
			break
		}
	}
	if end < 0 {
		return nil, errors.New("agent: keyed input boundary missing")
	}
	entries := path[:end]
	v, err := log.BuildView(entries)
	if err != nil {
		return nil, err
	}
	res := &Result{Thread: thread, Status: StatusReady, Messages: append([]schema.Message(nil), v.Messages...)}
	for i := len(v.Messages) - 1; i >= 0; i-- {
		if v.Messages[i].Role == schema.RoleAssistant {
			m := v.Messages[i]
			res.Message = &m
			break
		}
	}
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].Type != outputEntry.Name() {
			continue
		}
		d, err := outputEntry.Decode(entries[i])
		if err != nil {
			return nil, err
		}
		res.Output = append(json.RawMessage(nil), d.Value...)
		break
	}
	return res, nil
}

// Name returns the configured agent name.
func (a *Agent) Name() string { return a.cfg.Name }

// ModelInfo returns the configured model identity.
func (a *Agent) ModelInfo() model.Info { return a.cfg.Model.Info() }

// Text is the final assistant message's text.
func (r *Result) Text() string {
	if r == nil || r.Message == nil {
		return ""
	}
	return schema.Text(r.Message.Content)
}

// Interrupted reports whether the thread waits for an external answer.
func (r *Result) Interrupted() bool {
	return r != nil && len(r.Pending) > 0 && r.Status == StatusPaused
}

type inputReceiptData struct {
	Key   string `json:"key"`
	Input int    `json:"input"`
}

var inputReceipt = log.Register("agent/input", func(d inputReceiptData) error {
	if d.Key == "" {
		return errors.New("no key")
	}
	if d.Input < 0 {
		return errors.New("negative input")
	}
	return nil
})
