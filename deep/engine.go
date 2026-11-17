package deep

import (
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

// deepOn reports whether the definition wants the deep harness: the
// legacy marker or any deep-capability field (a bare SubAgents name list
// stays the engine's task allowlist).
func deepOn(def agent.Definition) bool {
	if _, ok := def.Extensions[ExtDeep]; ok || def.Agent != "" || def.NoGeneralPurpose ||
		len(def.FileTools) > 0 || len(def.Memory) > 0 || len(def.Remote) > 0 {
		return true
	}
	for _, sa := range def.SubAgents {
		if sa.Description != "" || sa.SystemPrompt != "" || sa.Model != "" || sa.Background {
			return true
		}
	}
	return false
}

// EngineAgent is a deep agent built in Go (any Option: tools, middleware,
// backends, function sub-agents, permissions with When, ...) served by the
// engine under a name (EngineHost.Agents, local.Config.DeepAgents): its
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
// (local.Open: runtime.Engine StartChildTask / ChildTaskStatus /
// UpdateChildTask / Cancel). Statuses are run statuses.
type BackgroundRuns interface {
	Start(ctx context.Context, c tool.Call, child agent.Definition, prompt, description, key string) (runID string, err error)
	Status(ctx context.Context, scope, runID string) (status, result string, err error)
	Update(ctx context.Context, scope, runID, text string) (newRunID string, err error)
	Cancel(ctx context.Context, scope, runID string) error
}

// EngineHost serves deep agent definitions on the engine: Assemble on
// its Host with the engine's strategies (Compacts, Gates: the engine
// compacts runs and dispatches every tool call itself), one cached
// harness per definition name.
type EngineHost struct {
	Host

	mu    sync.Mutex
	cache map[string]hostEntry // by definition name
}

// hostEntry is a built harness and what it was built from: a changed
// spec or a re-registered model (Engine.SetModel) rebuilds it.
type hostEntry struct {
	key    string
	models []model.Model
	hs     *Harness
}

// Middleware is the engine's DefinitionAgentMiddleware for deep agents:
// definitions without deep capabilities get none. One harness is kept per
// definition name (rebuilt when the definition or a resolved model
// changes, the replaced one closed). A definition whose harness cannot be
// built fails its model calls with the reason instead of silently running
// without the harness. The engine compacts runs itself, so the main agent
// has no summarization.
func (h *EngineHost) Middleware(def agent.Definition) []agentkit.Middleware {
	if !deepOn(def) {
		return nil
	}
	hs, err := h.harness(def)
	if err != nil {
		return []agentkit.Middleware{failedHarness{err}}
	}
	mws := hs.Middleware
	if len(hs.Tools) > 0 {
		mws = append([]agentkit.Middleware{toolsMW(hs.Tools)}, mws...)
	}
	return mws
}

// Close releases every cached harness.
func (h *EngineHost) Close() error {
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

// Check reports why this instance cannot run def's deep harness (an
// unregistered code agent, a malformed or mixed spec); nil for runnable
// definitions and for ones without deep capabilities
// (runtime.Config.CheckDefinition).
func (h *EngineHost) Check(def agent.Definition) error {
	if !deepOn(def) {
		return nil
	}
	return h.CheckDefinition(def)
}

// engine is the Host with the engine's strategies.
func (h *EngineHost) engine() Host {
	host := h.Host
	host.Compacts, host.Gates = true, true
	return host
}

func (h *EngineHost) harness(def agent.Definition) (*Harness, error) {
	if h.Models == nil {
		return nil, errors.New("deep: EngineHost.Models is required")
	}
	host := h.engine()
	// models are resolved on every lookup (cheap map reads) so a model
	// re-registered under the same name reaches the harness
	models, err := host.models(def)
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
	// built outside the lock: other definitions are not held up
	hs, err := host.assemble(def, models)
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

// engineChild is the engine definition of a declarative deep sub-agent
// (the general-purpose one: the parent's own setup) — itself a deep agent
// without sub-agents of its own.
func engineChild(parent agent.Definition, name string) (agent.Definition, bool) {
	child := agent.Definition{Name: name, Model: parent.Model, Policy: parent.Policy, Tools: parent.Tools,
		NoGeneralPurpose: true}
	switch {
	case name == GeneralPurpose && !parent.NoGeneralPurpose:
		child.Instructions = "You are a sub-agent. Complete the task you are given and reply with a complete, self-contained report."
	default:
		i := slices.IndexFunc(parent.SubAgents, func(s agent.SubAgent) bool { return s.Name == name })
		if i < 0 {
			return child, false
		}
		child.Instructions = parent.SubAgents[i].SystemPrompt
		if m := parent.SubAgents[i].Model; m != "" {
			child.Model = m
		}
	}
	return child, true
}

// engineBackground is a background sub-agent served as engine child runs
// (a RemoteAgent whose task id is "<scope>\n<run id>").
type engineBackground struct {
	runs  BackgroundRuns
	child agent.Definition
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
	run, err := b.runs.Start(ctx, c, b.child, text, text, c.RunID+"/deep-async/"+c.CallID)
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
