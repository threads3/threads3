package deep

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/model"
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

	mu    sync.Mutex
	cache map[string]*Harness
}

// Middleware is the engine's DefinitionAgentMiddleware for deep agents:
// definitions without ExtDeep get none. Harnesses are cached per
// definition name, model and spec.
func (h *EngineHost) Middleware(def agent.Definition) []agentkit.Middleware {
	raw, ok := def.Extensions[ExtDeep]
	if !ok {
		return nil
	}
	hs, err := h.harness(def, raw)
	if err != nil || hs == nil {
		return nil
	}
	mws := hs.Middleware
	if len(hs.Tools) > 0 {
		mws = append([]agentkit.Middleware{toolsMW(hs.Tools)}, mws...)
	}
	return mws
}

func (h *EngineHost) harness(def agent.Definition, raw json.RawMessage) (*Harness, error) {
	key := def.Name + "\x00" + def.Model + "\x00" + string(raw)
	h.mu.Lock()
	defer h.mu.Unlock()
	if hs, ok := h.cache[key]; ok {
		return hs, nil
	}
	var spec EngineSpec
	if len(bytes.TrimSpace(raw)) > 0 && string(raw) != "true" {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&spec); err != nil {
			return nil, fmt.Errorf("deep: %s: %w", ExtDeep, err)
		}
	}
	if h.Models == nil {
		return nil, fmt.Errorf("deep: EngineHost.Models is required")
	}
	m, err := h.Models(def.Model)
	if err != nil {
		return nil, err
	}
	opts := append([]Option{WithName(def.Name), WithTools(h.Tools...)}, h.Options...)
	if h.Saver != nil {
		opts = append(opts, WithCheckpointer(h.Saver))
	} else {
		opts = append(opts, InMemory())
	}
	for _, sa := range spec.SubAgents {
		s := SubAgent{Name: sa.Name, Description: sa.Description, SystemPrompt: sa.SystemPrompt}
		if sa.Model != "" {
			if s.Model, err = h.Models(sa.Model); err != nil {
				return nil, err
			}
		}
		opts = append(opts, WithSubAgents(s))
	}
	if spec.NoGeneralPurpose {
		opts = append(opts, WithoutGeneralPurpose())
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
	hs, err := NewHarness(m, opts...)
	if err != nil {
		return nil, err
	}
	if h.cache == nil || len(h.cache) >= 256 {
		h.cache = map[string]*Harness{}
	}
	h.cache[key] = hs
	return hs, nil
}

// toolsMW offers a harness' configured tools.
type toolsMW []tool.Tool

func (toolsMW) Name() string         { return "deep_tools" }
func (t toolsMW) Tools() []tool.Tool { return t }
