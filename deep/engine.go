package deep

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// ExtDeep marks an agent definition as a deep agent (agent.Definition
// Extensions key, value EngineSpec JSON). The engine then runs the
// definition with the deep harness — todo list, filesystem, sub-agents,
// summarization, skills, memory — so everything that serves engine runs
// (HTTP API, A2A, ACP, AG-UI, the platform and the app) serves deep agents
// too, with the engine's durability, policy and approvals.
const ExtDeep = "threads3.deep"

// EngineSpec is the declarative part of a deep agent served by the engine.
type EngineSpec struct {
	// SubAgents are added to the general-purpose one (Model = an engine
	// model name, "" = the definition's).
	SubAgents        []EngineSubAgent `json:"subagents,omitempty"`
	NoGeneralPurpose bool             `json:"no_general_purpose,omitempty"`
	// Skills / Memory are backend paths (see WithSkills / WithMemory).
	Skills []string `json:"skills,omitempty"`
	Memory []string `json:"memory,omitempty"`
	// FileTools limits the filesystem tools offered (empty = all).
	FileTools []string `json:"file_tools,omitempty"`
	// Remote names EngineHost.Remote sub-agents this agent may delegate
	// background tasks to.
	Remote []string `json:"remote,omitempty"`
}

// EngineSubAgent is a declarative sub-agent.
type EngineSubAgent struct {
	Name         string `json:"name"`
	Description  string `json:"description"`
	SystemPrompt string `json:"system_prompt,omitempty"`
	Model        string `json:"model,omitempty"`
	// Background offers the sub-agent to start_async_task instead of task
	// (on an EngineHost with Background: an engine child run).
	Background bool `json:"background,omitempty"`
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

// EngineHost serves deep agent definitions on the engine.
type EngineHost struct {
	// Models resolves engine model names (Engine.ResolveModel).
	Models func(name string) (model.Model, error)
	// Saver stores the sub-agents' threads (storesaver over the engine's
	// store; nil = in memory).
	Saver checkpoint.Saver
	// Tools are offered to sub-agents (default: none besides the harness').
	Tools []tool.Tool
	// Options are applied to every harness (backend, permissions, ...).
	Options []Option
	// Wake starts a new turn on an engine task when a remote background
	// task finished (local.Open: an enqueued run on the same task, whose
	// first model call carries the notification). nil = report on the
	// next user turn only.
	Wake func(ctx context.Context, def agent.Definition, taskID string)
	// Remote are remote async sub-agents offered to every deep definition
	// (by name in EngineSpec.Remote).
	Remote map[string]RemoteSubAgent
	// Children, when set, runs the harness' task() sub-agents as engine
	// child runs (runtime.Engine.RunChildTask: run records, approvals,
	// budget, recovery, the platform's trace) instead of child threads.
	Children func(ctx context.Context, c tool.Call, child agent.Definition, prompt, description, key string) tool.Result
	// Background, when set, serves EngineSubAgent.Background sub-agents
	// (start_async_task) as engine child runs: durable, recovered after a
	// restart, visible in the run tree; their end wakes the supervisor
	// through Wake.
	Background BackgroundRuns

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
// definitions without ExtDeep get none. One harness is kept per definition
// name (rebuilt when the spec or a resolved model changes, the replaced
// one closed). A definition whose harness cannot be built fails its model
// calls with the reason instead of silently running without the harness.
// The engine compacts runs itself, so the main agent has no summarization.
func (h *EngineHost) Middleware(def agent.Definition) []agentkit.Middleware {
	raw, ok := def.Extensions[ExtDeep]
	if !ok {
		return nil
	}
	hs, err := h.harness(def, raw)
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

func (h *EngineHost) harness(def agent.Definition, raw json.RawMessage) (*Harness, error) {
	if h.Models == nil {
		return nil, errors.New("deep: EngineHost.Models is required")
	}
	var spec EngineSpec
	if len(bytes.TrimSpace(raw)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&spec); err != nil {
			return nil, fmt.Errorf("deep: %s: %w", ExtDeep, err)
		}
	}
	// models are resolved on every lookup (cheap map reads) so a model
	// re-registered under the same name reaches the harness
	names := []string{def.Model}
	for _, sa := range spec.SubAgents {
		names = append(names, sa.Model)
	}
	models := make([]model.Model, len(names))
	for i, n := range names {
		if i > 0 && n == "" {
			continue
		}
		m, err := h.Models(n)
		if err != nil {
			return nil, err
		}
		models[i] = m
	}
	key := def.Model + "\x00" + string(raw)
	h.mu.Lock()
	e, ok := h.cache[def.Name]
	h.mu.Unlock()
	if ok && e.key == key && slices.EqualFunc(e.models, models, sameModel) {
		return e.hs, nil
	}
	// built outside the lock: other definitions are not held up
	hs, err := h.build(def, spec, models)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if cur, ok := h.cache[def.Name]; ok {
		if cur.key == key && slices.EqualFunc(cur.models, models, sameModel) {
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

func (h *EngineHost) build(def agent.Definition, spec EngineSpec, models []model.Model) (*Harness, error) {
	opts := append([]Option{WithName(def.Name), WithTools(h.Tools...), WithoutSummarization()}, h.Options...)
	if h.Saver != nil {
		opts = append(opts, WithCheckpointer(h.Saver))
	} else {
		opts = append(opts, InMemory())
	}
	for i, sa := range spec.SubAgents {
		sub := SubAgent{Name: sa.Name, Description: sa.Description, SystemPrompt: sa.SystemPrompt, Model: models[i+1]}
		switch {
		case !sa.Background:
			opts = append(opts, WithSubAgents(sub))
		case h.Background == nil: // no engine runs: an in-process background task
			opts = append(opts, WithAsyncSubAgents(sub))
		}
	}
	if spec.NoGeneralPurpose {
		opts = append(opts, WithoutGeneralPurpose())
	}
	if h.Children != nil {
		children := h.Children
		opts = append(opts, WithSubAgentRunner(func(ctx context.Context, c tool.Call, t TaskRequest) (tool.Result, bool) {
			child, ok := engineChild(def, spec, t.Agent)
			if !ok {
				return tool.Result{}, false
			}
			if len(t.ResponseSchema) > 0 {
				child.Output = &agent.OutputSpec{Schema: t.ResponseSchema}
			}
			return children(ctx, c, child, t.Prompt, t.Description, c.RunID+"/deep-task/"+c.CallID), true
		}))
	}
	if len(spec.Skills) > 0 {
		opts = append(opts, WithSkills(spec.Skills...))
	}
	if len(spec.Memory) > 0 {
		opts = append(opts, WithMemory(spec.Memory...))
	}
	if len(spec.FileTools) > 0 {
		opts = append(opts, WithFileTools(spec.FileTools...))
	}
	for _, sa := range spec.SubAgents {
		if !sa.Background || h.Background == nil {
			continue
		}
		child, _ := engineChild(def, spec, sa.Name)
		opts = append(opts, WithRemoteSubAgents(RemoteSubAgent{Name: sa.Name, Description: sa.Description,
			Agent: engineBackground{runs: h.Background, child: child}}))
	}
	for _, n := range spec.Remote {
		r, ok := h.Remote[n]
		if !ok {
			return nil, fmt.Errorf("deep: %s: unknown remote sub-agent %q", ExtDeep, n)
		}
		opts = append(opts, WithRemoteSubAgents(r))
	}
	if h.Wake != nil {
		wake := h.Wake
		opts = append(opts, WithWake(func(ctx context.Context, taskID string) { wake(ctx, def, taskID) }, 0))
	}
	return NewHarness(models[0], opts...)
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

// sameModel compares models without panicking on uncomparable values.
func sameModel(a, b model.Model) (same bool) {
	defer func() {
		if recover() != nil {
			same = reflect.DeepEqual(a, b)
		}
	}()
	return a == b
}

// engineChild is the engine definition of a declarative deep sub-agent
// (the general-purpose one: the parent's own setup) — itself a deep agent
// without sub-agents of its own.
func engineChild(parent agent.Definition, spec EngineSpec, name string) (agent.Definition, bool) {
	child := agent.Definition{Name: name, Model: parent.Model, Policy: parent.Policy, Tools: parent.Tools,
		Extensions: map[string]json.RawMessage{ExtDeep: json.RawMessage(`{"no_general_purpose":true}`)}}
	switch {
	case name == GeneralPurpose && !spec.NoGeneralPurpose:
		child.Instructions = "You are a sub-agent. Complete the task you are given and reply with a complete, self-contained report."
	default:
		i := slices.IndexFunc(spec.SubAgents, func(s EngineSubAgent) bool { return s.Name == name })
		if i < 0 {
			return child, false
		}
		child.Instructions = spec.SubAgents[i].SystemPrompt
		if m := spec.SubAgents[i].Model; m != "" {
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
