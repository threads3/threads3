package deep

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/provider"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/tool"
)

// Host is where an assembled definition runs: the strategies a library
// agent (FromDefinition) and the engine (runtime, through Harnesses)
// decide differently.
// Assemble turns an agent.Definition into the one deep capability stack
// against a Host; the zero Host is a library agent with providers from
// the environment, sub-agents on in-memory child threads, deep's own
// context management and the definition's policy and budget as
// middleware. Every assembled agent gets context management: the host's
// Compaction or deep's.
type Host struct {
	// Models resolves definition model names ("" = the default model;
	// nil = provider.Open, "provider:model" from the environment).
	Models func(name string) (model.Model, error)
	// Saver stores sub-agent threads (nil = in memory).
	Saver checkpoint.Saver
	// Tools are offered to the agent and its sub-agents.
	Tools []tool.Tool
	// Options are applied to every assembly before the definition's:
	// file and memory storage (WithBackend, WithFilesystem, WithKVStore),
	// permissions, skills, ...
	Options []Option
	// Agents are the code agents definitions may name (Definition.Agent).
	Agents map[string]EngineAgent
	// Remote are remote async sub-agents definitions may name
	// (Definition.Remote).
	Remote map[string]RemoteSubAgent
	// SubAgents resolves the registered sub-agents a definition names
	// without declaring them (bare SubAgents entries, run with their own
	// tool set) and may override the general-purpose one (the engine:
	// Config.SubAgents, then Config.SubAgentSource). Needs Children.
	SubAgents func(scope, name string) (agent.Definition, bool)
	// Skills is the host's skill catalog for a definition (read on every
	// model call: the engine swaps its catalog live); a definition listing
	// "skill" gets the skill tool, the catalog in its prompt and
	// include_tools gating over every offered tool. nil = no host skills.
	Skills func(def agent.Definition) *skills.Catalog
	// SkillTools are the tools a read skill's include_tools may disclose
	// beyond those the definition lists (the engine: its registry; plan
	// mode keeps read-only ones).
	SkillTools func() []tool.Tool
	// Memory is the host's long-term memory (store and per-call access):
	// a definition listing memory_* tools gets those tools. The memory
	// snapshot is the host's (the engine seeds it into a task's first
	// run). nil = no host memory.
	Memory *memory.ToolsConfig
	// GeneralPrompt replaces the general-purpose sub-agent's
	// instructions for host child runs ("" = deep's).
	GeneralPrompt string
	// Children, when set, runs task() sub-agents as host child runs
	// (the engine: runtime.Engine.RunChildTask — run records, approvals,
	// budget, recovery, trace) instead of child threads.
	Children func(ctx context.Context, c tool.Call, child agent.Definition, prompt, description, key string) tool.Result
	// Background, when set, serves SubAgent.Background sub-agents
	// (start_async_task) as host runs (durable, recovered after a
	// restart, visible in the run tree; their end wakes the supervisor
	// through Wake); nil = in-process background tasks.
	Background BackgroundRuns
	// Wake starts a new turn on a task when a background task finished
	// (the engine: an enqueued run on the same task, whose first model
	// call carries the notification). nil = report on the next user turn
	// only.
	Wake func(ctx context.Context, def agent.Definition, taskID string)
	// Compaction manages the main agent's context (the engine: its
	// persisted compaction); nil = deep's (old write/edit contents
	// truncated, request-only summarization, compact_conversation).
	// In-process sub-agents keep deep's.
	Compaction agentkit.Middleware
	// Gates: the host decides every tool call (the engine's dispatch:
	// policy, approvals, budget); false = the assembly enforces
	// Definition.Policy (main agent and sub-agents) and Definition.Budget
	// as middleware.
	Gates bool
}

// Assemble builds the deep harness of def on h (see Harness; Close it).
// A definition naming a code agent (Definition.Agent) gets that agent's
// options; the deep capability fields must then be empty.
func Assemble(def agent.Definition, h Host) (*Harness, error) {
	models, err := h.models(def)
	if err != nil {
		return nil, err
	}
	return h.assemble(def, models)
}

// FromDefinition builds a library agent for def on h: the assembled
// harness plus the agent-level settings the engine applies itself on its
// runs — instructions, sampling, structured output, fallback models.
// Definition.Tools are not resolved (pass tools in Host.Tools); skills
// come from Host.Options (WithSkills).
func FromDefinition(def agent.Definition, h Host) (*Agent, error) {
	models, err := h.models(def)
	if err != nil {
		return nil, err
	}
	opts, err := h.options(def, models)
	if err != nil {
		return nil, err
	}
	if def.Agent == "" {
		opts = append(opts, WithSystemPrompt(def.Instructions))
	}
	opts = append(opts, WithAgentOptions(agentkit.WithModelSettings(agentkit.ModelSettings{MaxOutputTokens: def.MaxOutputTokens,
		Temperature: def.Temperature, TopP: def.TopP, Stop: def.Stop, Thinking: def.Thinking})))
	if def.Output != nil {
		opts = append(opts, WithAgentOptions(agentkit.WithResponseSchema(def.Output.Schema)))
	}
	if len(def.FallbackModels) > 0 {
		var fb []model.Model
		for _, n := range def.Normalize().FallbackModels {
			m, err := h.model(n)
			if err != nil {
				return nil, err
			}
			fb = append(fb, m)
		}
		opts = append(opts, WithMiddleware(agentkit.ModelFallback(fb...)))
	}
	return New(models[0], opts...)
}

// CheckDefinition reports why h cannot assemble def (an unregistered
// code agent, a code agent with deep capability fields); nil otherwise.
func (h Host) CheckDefinition(def agent.Definition) error {
	if def.Agent == "" {
		return nil
	}
	if len(def.SubAgents) > 0 || def.NoGeneralPurpose || len(def.Skills) > 0 || len(def.Memory) > 0 || len(def.FileTools) > 0 || len(def.Remote) > 0 {
		return fmt.Errorf("deep: agent %q is a code agent; configure it in its options, not in the definition", def.Agent)
	}
	if _, ok := h.Agents[def.Agent]; !ok {
		return fmt.Errorf("deep: code agent %q is not registered on this instance (runtime.Config.Deep.Agents / local.Config.DeepAgents)", def.Agent)
	}
	return nil
}

func (h Host) model(name string) (model.Model, error) {
	if h.Models == nil {
		return provider.Open(name)
	}
	return h.Models(name)
}

// models resolves the definition's model and its sub-agents' (nil for a
// sub-agent on the parent's model).
func (h Host) models(def agent.Definition) ([]model.Model, error) {
	if err := h.CheckDefinition(def); err != nil {
		return nil, err
	}
	m, err := h.model(def.Model)
	if err != nil {
		return nil, err
	}
	models := []model.Model{m}
	for _, sa := range def.SubAgents {
		var sm model.Model
		if sa.Model != "" {
			if sm, err = h.model(sa.Model); err != nil {
				return nil, err
			}
		}
		models = append(models, sm)
	}
	return models, nil
}

func (h Host) assemble(def agent.Definition, models []model.Model) (*Harness, error) {
	opts, err := h.options(def, models)
	if err != nil {
		return nil, err
	}
	return NewHarness(models[0], opts...)
}

// options is the one translation of a definition into deep options.
func (h Host) options(def agent.Definition, models []model.Model) ([]Option, error) {
	if len(models) != 1+len(def.SubAgents) {
		return nil, errors.New("deep: models do not match the definition's sub-agents")
	}
	opts := append([]Option{WithName(def.Name), WithTools(h.Tools...)}, h.Options...)
	if def.Agent != "" {
		// the agent's own options, then what the host must own
		opts = append(opts, h.Agents[def.Agent].Options...)
		opts = append(opts, WithName(def.Name))
	}
	if h.Compaction != nil {
		mw := h.Compaction
		opts = append(opts, func(c *config) error { c.compaction = mw; return nil })
	}
	if h.Saver != nil {
		opts = append(opts, WithCheckpointer(h.Saver))
	} else {
		opts = append(opts, InMemory())
	}
	subs := deepOn(def) || slices.Contains(def.Tools, "task")
	if !deepOn(def) {
		// lean: only the capabilities the definition lists (task, skill,
		// memory)
		opts = append(opts, withLean())
		if !subs || !generalOffered(def) {
			opts = append(opts, WithoutGeneralPurpose())
		}
	}
	hosted := h.Children != nil
	for i, sa := range def.SubAgents {
		if !subs {
			break
		}
		if !declared(sa) && generalName(sa.Name) {
			continue // the general-purpose sub-agent (generalOffered)
		}
		sub := SubAgent{Name: sa.Name, Description: sa.Description, SystemPrompt: sa.SystemPrompt, Model: models[i+1],
			hosted: hosted && !declared(sa)}
		switch {
		case !sa.Background:
			opts = append(opts, WithSubAgents(sub))
		case h.Background == nil: // no host runs: an in-process background task
			sub.hosted = false
			opts = append(opts, WithAsyncSubAgents(sub))
		default:
			if !declared(sa) {
				// a registered collaborator may also run in the foreground
				opts = append(opts, WithSubAgents(sub))
			}
			name := sa.Name
			opts = append(opts, WithRemoteSubAgents(RemoteSubAgent{Name: sa.Name, Description: sa.Description,
				Agent: engineBackground{runs: h.Background, child: func(scope string) (agent.Definition, bool) { return h.child(def, scope, name) }}}))
		}
	}
	if def.NoGeneralPurpose {
		opts = append(opts, WithoutGeneralPurpose())
	}
	if hosted {
		children := h.Children
		opts = append(opts, WithSubAgentRunner(func(ctx context.Context, c tool.Call, t TaskRequest) (tool.Result, bool) {
			child, ok := h.child(def, c.Scope, t.Agent)
			if !ok {
				return tool.Result{}, false
			}
			if len(t.ResponseSchema) > 0 {
				child.Output = &agent.OutputSpec{Schema: t.ResponseSchema}
			}
			return children(ctx, c, child, t.Prompt, t.Description, c.RunID+"/deep-task/"+c.CallID), true
		}))
	}
	if len(def.Memory) > 0 {
		opts = append(opts, WithMemory(def.Memory...))
	}
	if len(def.FileTools) > 0 {
		opts = append(opts, WithFileTools(def.FileTools...))
	}
	if h.Skills != nil && slices.Contains(def.Tools, "skill") {
		opts = append(opts, h.skillOptions(def))
	}
	if h.Memory != nil {
		var ts []tool.Tool
		for _, t := range memory.Tools(*h.Memory) {
			if slices.Contains(def.Tools, t.Spec().Name) {
				ts = append(ts, t)
			}
		}
		if len(ts) > 0 {
			opts = append(opts, func(c *config) error { c.memTools = ts; return nil })
		}
	}
	for _, n := range def.Remote {
		r, ok := h.Remote[n]
		if !ok {
			return nil, fmt.Errorf("deep: unknown remote sub-agent %q", n)
		}
		opts = append(opts, WithRemoteSubAgents(r))
	}
	if h.Wake != nil {
		wake := h.Wake
		opts = append(opts, WithWake(func(ctx context.Context, taskID string) { wake(ctx, def, taskID) }, 0))
	}
	if !h.Gates {
		// Env stays zero: the library cannot vouch that exec runs sandboxed
		gate := prebuilt.Policy(prebuilt.PolicyConfig{Policy: def.Policy})
		opts = append(opts, WithMiddleware(gate), withSubAgentMiddleware(gate))
		if b := def.Normalize().Budget; b != (agent.Budget{}) {
			opts = append(opts, WithMiddleware(prebuilt.Budget(prebuilt.BudgetConfig{MaxTurns: b.MaxTurns,
				MaxInputTokens: int(b.MaxInputTokens), MaxOutputTokens: int(b.MaxOutputTokens), MaxDuration: b.MaxActiveTime})))
		}
	}
	return opts, nil
}

// skillOptions gives def the host's skills.
func (h Host) skillOptions(def agent.Definition) Option {
	cat := func(context.Context) *skills.Catalog { return h.Skills(def) }
	var resolve func(string, *agentkit.Runtime) []tool.Tool
	if h.SkillTools != nil {
		plan := def.Policy.Mode == policy.ModePlan
		resolve = func(pattern string, _ *agentkit.Runtime) []tool.Tool {
			var out []tool.Tool
			for _, t := range h.SkillTools() {
				s := t.Spec()
				if ok, _ := path.Match(pattern, s.Name); (ok || pattern == s.Name) && (!plan || s.Effect == tool.EffectReadOnly) {
					out = append(out, t)
				}
			}
			return out
		}
	}
	return func(c *config) error { c.skillCat, c.skillRes = cat, resolve; return nil }
}

// withLean builds only the capabilities the definition asked for (its
// sub-agents), without the todo list, file system, context management
// and the rest of the deep stack: the host is the rest of the agent.
func withLean() Option { return func(c *config) error { c.lean = true; return nil } }

// withSubAgentMiddleware adds middleware to every declarative sub-agent
// the harness builds (the library host's policy gate).
func withSubAgentMiddleware(ms ...agentkit.Middleware) Option {
	return func(c *config) error { c.subMW = append(slices.Clone(c.subMW), ms...); return nil }
}
