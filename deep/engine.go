package deep

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// ExtDeep is the legacy definition extension marking a deep agent
// (agent.Definition Extensions key). It is read — stored runs keep it —
// but no longer written: a definition is deep when it names a code agent
// (Definition.Agent) or declares deep capabilities (rich SubAgents,
// NoGeneralPurpose, FileTools, Memory, Remote). The engine then runs the
// definition with the deep harness — todo list, filesystem, sub-agents,
// skills, memory — so everything that serves engine runs (HTTP API, A2A,
// ACP, AG-UI, the platform and the app) serves deep agents too, with the
// engine's durability, policy and approvals.
const ExtDeep = "threads3.deep"

// deepOn reports whether the definition wants the full deep harness:
// the legacy marker or any deep-capability field (bare SubAgents names
// are registered collaborators, not declarations).
func deepOn(def agent.Definition) bool {
	if _, ok := def.Extensions[ExtDeep]; ok || def.Agent != "" || def.NoGeneralPurpose ||
		len(def.FileTools) > 0 || len(def.Memory) > 0 || len(def.Remote) > 0 {
		return true
	}
	return slices.ContainsFunc(def.SubAgents, declared)
}

// declared reports whether a sub-agent entry declares the sub-agent
// inline (else it names a registered one).
func declared(sa agent.SubAgent) bool {
	return sa.Description != "" || sa.SystemPrompt != "" || sa.Model != ""
}

// assembled reports whether def gets an assembled stack: the full deep
// harness, or — listing task / skill / memory tools — those capabilities
// alone (lean).
func assembled(def agent.Definition) bool {
	return deepOn(def) || slices.ContainsFunc(def.Tools, func(n string) bool {
		return n == "task" || n == "skill" || n == "memory_write" || n == "memory_search" || n == "memory_delete"
	})
}

// SubAgentTools are the tools of deep's sub-agent capability (task and
// the background task tools) for catalogs and lookups of a host that
// assembles definitions (tool pickers, effect lookups): specs only —
// the assembled agents run their own instances.
func SubAgentTools() []tool.Tool {
	return append((&subAgents{}).Tools(), newAsyncSubAgents(nil, 0, 0).Tools()...)
}

// generalName reports whether name means the general-purpose sub-agent
// ("general" is the engine's former name for it).
func generalName(name string) bool { return name == GeneralPurpose || name == "general" }

// generalOffered reports whether def's agent may spawn the
// general-purpose sub-agent: a deep agent unless it opted out; a lean one
// without a sub-agent allowlist or with the general one on it.
func generalOffered(def agent.Definition) bool {
	if def.NoGeneralPurpose {
		return false
	}
	return deepOn(def) || len(def.SubAgents) == 0 || slices.ContainsFunc(def.SubAgents, func(s agent.SubAgent) bool { return generalName(s.Name) })
}

// EngineAgent is a deep agent built in Go (any Option: tools, middleware,
// backends, function sub-agents, permissions with When, ...) served by the
// engine under a name (Host.Agents, runtime.Config.Deep.Agents): its
// definition only names it (EngineDefinition), so every instance and
// restart must register the same name — a run that finds none fails with
// the name in the error. Checkpointing, summarization and the engine's
// sub-agent runs are the host's: a WithCheckpointer / WithStore /
// InMemory among Options is overridden.
type EngineAgent struct {
	// Model is the engine model name ("" = the default model).
	Model   string
	Options []Option
	// Version, when set, goes into the definition (and its digest):
	// change it with each release of the agent's code.
	Version string
}

// EngineDefinition is the agent definition that runs a registered code
// agent on the engine (HTTP, A2A, AG-UI, ACP, triggers serve it by name).
func EngineDefinition(name string, a EngineAgent, pol policy.Config) agent.Definition {
	return agent.Definition{Name: name, Model: a.Model, Policy: pol, Agent: name, Version: a.Version}
}

// BackgroundRuns runs a harness' background tasks as engine child runs
// (the engine: Engine.StartChildTask / ChildTaskStatus /
// UpdateChildTask / Cancel). Statuses are run statuses.
type BackgroundRuns interface {
	Start(ctx context.Context, c tool.Call, child agent.Definition, prompt, description, key string) (runID string, err error)
	Status(ctx context.Context, scope, runID string) (status, result string, err error)
	Update(ctx context.Context, scope, runID, text string) (newRunID string, err error)
	Cancel(ctx context.Context, scope, runID string) error
}

// Harnesses keeps one assembled harness per definition name for a host
// running many definitions (the engine: runtime assembles every deep
// definition through it). A harness is rebuilt — the old one closed —
// when the definition or a resolved model changes (Engine.SetModel).
type Harnesses struct {
	host  Host
	mu    sync.Mutex
	cache map[string]hostEntry // by definition name
}

// NewHarnesses assembles definitions on h.
func NewHarnesses(h Host) *Harnesses { return &Harnesses{host: h} }

// hostEntry is a built harness and what it was built from.
type hostEntry struct {
	key    string
	models []model.Model
	hs     *Harness
}

// Middleware is def's assembled stack (its tools offered by a
// `deep_tools` middleware); none for definitions without deep
// capabilities. A definition whose harness cannot be built fails its
// model calls with the reason instead of silently running without it.
func (h *Harnesses) Middleware(def agent.Definition) []agentkit.Middleware {
	if !assembled(def) {
		return nil
	}
	hs, err := h.Get(def)
	if err != nil {
		return []agentkit.Middleware{failedHarness{err}}
	}
	mws := hs.Middleware
	if len(hs.Tools) > 0 {
		mws = append([]agentkit.Middleware{toolsMW(hs.Tools)}, mws...)
	}
	return mws
}

// Check reports why def's harness cannot be assembled here (an
// unregistered code agent, a mixed spec); nil for runnable definitions
// and for ones without deep capabilities.
func (h *Harnesses) Check(def agent.Definition) error {
	if !assembled(def) {
		return nil
	}
	return h.host.CheckDefinition(def)
}

// Close releases every cached harness.
func (h *Harnesses) Close() error {
	h.mu.Lock()
	cache := h.cache
	h.cache = nil
	h.mu.Unlock()
	var errs []error
	for _, e := range cache {
		errs = append(errs, e.hs.Close())
	}
	return errors.Join(errs...)
}

// Get returns def's harness, assembling it when the definition or one of
// its resolved models changed (built outside the lock).
func (h *Harnesses) Get(def agent.Definition) (*Harness, error) {
	// models are resolved on every lookup (cheap map reads) so a model
	// re-registered under the same name reaches the harness
	models, err := h.host.models(def)
	if err != nil {
		return nil, err
	}
	key := def.Digest()
	h.mu.Lock()
	e, ok := h.cache[def.Name]
	h.mu.Unlock()
	if ok && e.key == key && slices.EqualFunc(e.models, models, model.Same) {
		return e.hs, nil
	}
	hs, err := h.host.assemble(def, models)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if cur, ok := h.cache[def.Name]; ok {
		if cur.key == key && slices.EqualFunc(cur.models, models, model.Same) {
			// built concurrently by another run: keep the first one
			hs.Close()
			return cur.hs, nil
		}
		cur.hs.Close()
	}
	if h.cache == nil {
		h.cache = map[string]hostEntry{}
	}
	h.cache[def.Name] = hostEntry{key: key, models: models, hs: hs}
	return hs, nil
}

// toolsMW offers a harness' configured tools.
type toolsMW []tool.Tool

func (toolsMW) Name() string         { return "deep_tools" }
func (t toolsMW) Tools() []tool.Tool { return t }

// failedHarness stands in for a harness that could not be built.
type failedHarness struct{ err error }

func (failedHarness) Name() string { return "deep_harness" }
func (f failedHarness) WrapModelCall(context.Context, *agentkit.ModelRequest, agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	return nil, f.err
}

// GeneralPrompt is the general-purpose sub-agent's instructions.
const GeneralPrompt = "You are a sub-agent completing a delegated task. Work autonomously; the parent agent only sees your final message, so end with a concise, complete report of what you did and found."

// child is the definition a host runs for parent's sub-agent name (ok
// false: not a sub-agent the host runs — a code agent's own sub-agents
// stay in-process). Declared sub-agents and the general-purpose one are
// derived from the parent; registered ones come from Host.SubAgents.
func (h Host) child(parent agent.Definition, scope, name string) (agent.Definition, bool) {
	i := slices.IndexFunc(parent.SubAgents, func(s agent.SubAgent) bool { return s.Name == name })
	if i >= 0 && declared(parent.SubAgents[i]) {
		sa := parent.SubAgents[i]
		child := agent.Definition{Name: name, Model: cmp.Or(sa.Model, parent.Model), Policy: parent.Policy,
			Tools: removeTask(parent.Tools), NoGeneralPurpose: true, Instructions: sa.SystemPrompt}
		return child, true
	}
	gp := generalName(name) && generalOffered(parent)
	if i < 0 && !gp {
		return agent.Definition{}, false
	}
	if h.SubAgents != nil {
		if d, ok := h.SubAgents(scope, name); ok {
			return d, true
		}
	}
	if !gp {
		return agent.Definition{}, false
	}
	prompt := cmp.Or(h.GeneralPrompt, GeneralPrompt)
	if deepOn(parent) {
		// a deep agent's sub-agent: the parent's setup, no sub-agents
		return agent.Definition{Name: GeneralPurpose, Model: parent.Model, Policy: parent.Policy, Tools: removeTask(parent.Tools),
			NoGeneralPurpose: true, Instructions: prompt}, true
	}
	child := parent
	child.Name, child.Instructions = GeneralPurpose, prompt
	child.Tools = removeTask(parent.Tools)
	child.SubAgents, child.Handoffs, child.Output = nil, nil, nil
	return child, true
}

func removeTask(tools []string) []string {
	return slices.DeleteFunc(slices.Clone(tools), func(n string) bool { return n == "task" })
}

// engineBackground is a background sub-agent served as engine child runs
// (a RemoteAgent whose task id is "<scope>\n<run id>").
type engineBackground struct {
	runs  BackgroundRuns
	child func(scope string) (agent.Definition, bool)
}

func (engineBackground) wakesSupervisor() {}

func splitRun(id string) (scope, run string) {
	scope, run, _ = strings.Cut(id, "\n")
	return scope, run
}

func (b engineBackground) Start(ctx context.Context, key, text string) (string, error) {
	c, ok := tool.CallFrom(ctx)
	if !ok {
		return "", fmt.Errorf("deep: background task outside a tool call")
	}
	child, ok := b.child(c.Scope)
	if !ok {
		return "", fmt.Errorf("deep: unknown background sub-agent")
	}
	run, err := b.runs.Start(ctx, c, child, text, text, c.RunID+"/deep-async/"+c.CallID)
	if err != nil {
		return "", err
	}
	return c.Scope + "\n" + run, nil
}

func (b engineBackground) Status(ctx context.Context, id string) (string, string, error) {
	scope, run := splitRun(id)
	st, res, err := b.runs.Status(ctx, scope, run)
	if err != nil {
		return "", "", err
	}
	switch st {
	case store.RunSucceeded:
		return TaskSuccess, res, nil
	case store.RunFailed:
		return TaskError, res, nil
	case store.RunCancelled:
		return TaskCancelled, "", nil
	case store.RunWaiting:
		return TaskWaiting, "", nil
	}
	return TaskRunning, "", nil
}

func (b engineBackground) Update(ctx context.Context, id, text string) (string, error) {
	scope, run := splitRun(id)
	next, err := b.runs.Update(ctx, scope, run, text)
	if err != nil {
		return "", err
	}
	return scope + "\n" + next, nil
}

func (b engineBackground) Cancel(ctx context.Context, id string) error {
	scope, run := splitRun(id)
	return b.runs.Cancel(ctx, scope, run)
}
