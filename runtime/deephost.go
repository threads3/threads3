package runtime

import (
	"context"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/tool"
)

// DeepConfig is what the host adds to the engine's assembly of agent
// definitions (deep.Assemble): the engine supplies the hosting strategies
// itself — models, sub-agent threads in its store, sub-agents and
// background tasks as child runs, wake-ups, its own compaction and tool
// gating.
type DeepConfig struct {
	// Agents are the code agents definitions may name (Definition.Agent;
	// deep.EngineDefinition).
	Agents map[string]deep.EngineAgent
	// Remote are remote async sub-agents definitions may name
	// (Definition.Remote).
	Remote map[string]deep.RemoteSubAgent
	// Tools are offered to every assembled agent and its sub-agents.
	Tools []tool.Tool
	// Options are applied to every assembly (file backend, permissions,
	// skills dirs, ...).
	Options []deep.Option
}

// deepScope is the kernel store scope of deep sub-agent threads (deleted
// with the run, like SubThreadScopes).
const deepScope = "deep-subagents"

// initDeep builds the engine's deep host.
func (e *Engine) initDeep() {
	var saver checkpoint.Saver = storesaver.New(e.store, deepScope)
	if e.cfg.CheckpointKey != nil {
		saver, _ = checkpoint.Encrypted(saver, e.cfg.CheckpointKey) // key checked at New
	}
	d := e.cfg.Deep
	var skillsOf func(agent.Definition) *skills.Catalog
	if e.cfg.Skills != nil { // SetSkills swaps the catalog live
		skillsOf = e.skillsFor
	}
	var mem *memory.ToolsConfig
	if e.cfg.Memory != nil {
		mc := memoryToolsConfig(e.cfg.Memory)
		mem = &mc
	}
	e.deep = deep.NewHarnesses(deep.Host{
		Skills:  skillsOf,
		Memory:  mem,
		Models:  func(n string) (model.Model, error) { return e.ResolveModel(n) },
		Saver:   saver,
		Tools:   d.Tools,
		Options: d.Options,
		Agents:  d.Agents,
		Remote:  d.Remote,
		// registered collaborators (and a host-defined general one)
		SubAgents: func(scope, name string) (agent.Definition, bool) {
			if def, ok := e.cfg.SubAgents[name]; ok {
				return def, true
			}
			if e.cfg.SubAgentSource != nil {
				return e.cfg.SubAgentSource(scope, name)
			}
			return agent.Definition{}, false
		},
		GeneralPrompt: prompt(e.cfg.Prompts.SubAgent, ""),
		SkillTools:    e.tools.All,
		Children: func(ctx context.Context, c tool.Call, child agent.Definition, prompt, desc, key string) tool.Result {
			return e.RunChildTask(ctx, c, child, prompt, desc, key)
		},
		Background: childRuns{e},
		// a background task finished: the agent takes a turn on its task
		// (queued after an active run)
		Wake: func(ctx context.Context, def agent.Definition, taskID string) {
			_, _ = e.Submit(ctx, SubmitRequest{TaskID: taskID, Definition: def, Multitask: MultitaskEnqueue,
				Input: TextInput("[background task update: see the notification]")})
		},
		Compaction: engineCompaction{e}, // compactNow
		Gates:      true,                // toolGuard + engineTool dispatch
	})
}

// childRuns serves deep background tasks as engine child runs.
type childRuns struct{ e *Engine }

func (r childRuns) Start(ctx context.Context, c tool.Call, child agent.Definition, prompt, desc, key string) (string, error) {
	return r.e.StartChildTask(ctx, c, child, prompt, desc, key)
}

func (r childRuns) Status(ctx context.Context, scope, runID string) (string, string, error) {
	return r.e.ChildTaskStatus(ctx, scope, runID)
}

func (r childRuns) Update(ctx context.Context, scope, runID, text string) (string, error) {
	return r.e.UpdateChildTask(ctx, scope, runID, text)
}

func (r childRuns) Cancel(ctx context.Context, scope, runID string) error {
	return r.e.Cancel(WithScope(ctx, scope), runID)
}
