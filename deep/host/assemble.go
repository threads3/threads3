// Package host assembles serializable agent.Definition values into deep
// harnesses using tools, models and other strategies supplied by the host.
// Application code embedding deep directly does not need this package.
package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/deep/internal/hostbridge"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/memory"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/skills"
	"github.com/threads3/threads3/tool"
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
	// Sessions is the session-log store sub-agent threads run on
	// (deep.WithSessionStore); nil = in memory.
	Sessions log.Store
	// Tools are offered to the agent and its sub-agents.
	Tools []tool.Tool
	// Options are applied to every assembly before the definition's:
	// file and memory storage (WithBackend, WithFilesystem, WithKVStore),
	// permissions, skills, ...
	Options []deep.Option
	// Agents are the code agents definitions may name (Definition.Agent).
	Agents map[string]EngineAgent
	// Remote are remote async sub-agents definitions may name
	// (Definition.Remote).
	Remote map[string]deep.RemoteSubAgent
	// SubAgents resolves the registered sub-agents a definition names
	// without declaring them (bare SubAgents entries, run with their own
	// tool set) and may override the general-purpose one. Needs Children.
	SubAgents func(scope, name string) (agent.Definition, bool)
	// Skills is the host's skill catalog for a definition (read on every
	// model call: the engine swaps its catalog live); a definition listing
	// "skill" gets the skill tool, the catalog in its prompt and
	// include_tools gating over every offered tool. nil = no host skills.
	Skills func(def agent.Definition) *skills.Catalog
	// SkillTools are the tools a read skill's include_tools may disclose
	// beyond those the definition lists.
	SkillTools func() []tool.Tool
	// AssetRefs resolves the digest-pinned asset versions used by a definition
	// (for example after rollout routing). They are recorded on every successful model
	// response of the assembled agent and its in-process sub-agents.
	AssetRefs func(def agent.Definition) ([]assets.Ref, error)
	// Memory is the host's long-term memory (store and per-call access):
	// a definition listing memory_* tools gets those tools. nil = no host memory.
	Memory *memory.ToolsConfig
	// GeneralPrompt replaces the general-purpose sub-agent's
	// instructions for host child runs ("" = deep.GeneralPrompt).
	GeneralPrompt string
	// Children, when set, runs task() sub-agents as host child runs
	// instead of child threads.
	Children func(ctx context.Context, c tool.Call, child agent.Definition, prompt, description, key string) tool.Result
	// Background, when set, serves SubAgent.Background sub-agents
	// (start_async_task) as host runs; nil = in-process background tasks.
	Background BackgroundRuns
	// Wake starts a new turn on a task when a background task finished.
	Wake func(ctx context.Context, def agent.Definition, taskID string)
	// Compaction manages the main agent's context; nil = deep's.
	Compaction agent.Middleware
	// Gates: the host decides every tool call; false = the assembly enforces
	// Definition.Policy and Definition.Budget as middleware.
	Gates bool
}

// Assemble builds the deep harness of def on h (see deep.Harness; Close it).
// A definition naming a code agent (Definition.Agent) gets that agent's
// options; the deep capability fields must then be empty.
func Assemble(def agent.Definition, h Host) (*deep.Harness, error) {
	models, err := h.models(def)
	if err != nil {
		return nil, err
	}
	return h.assemble(def, models)
}

// FromDefinition builds a library agent for def on h: the assembled
// harness plus the agent-level settings the engine applies itself on its
// runs — instructions, sampling, structured output, fallback models.
func FromDefinition(def agent.Definition, h Host) (*deep.Agent, error) {
	models, err := h.models(def)
	if err != nil {
		return nil, err
	}
	opts, err := h.options(def, models)
	if err != nil {
		return nil, err
	}
	if def.Agent == "" {
		opts = append(opts, deep.WithSystemPrompt(def.Instructions))
	}
	opts = append(opts, deep.WithAgentOptions(func(c *agent.Config) {
		c.MaxOutputTokens, c.Temperature, c.TopP, c.Stop, c.Thinking = def.MaxOutputTokens, def.Temperature, def.TopP, append([]string(nil), def.Stop...), def.Thinking
	}))
	if def.Output != nil {
		opts = append(opts, deep.WithAgentOptions(func(c *agent.Config) {
			c.Output = &agent.OutputSpec{Schema: append(json.RawMessage(nil), def.Output.Schema...)}
		}))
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
		opts = append(opts, deep.WithMiddleware(deep.ModelFallback(fb...)))
	}
	return deep.New(models[0], opts...)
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
		return fmt.Errorf("deep: code agent %q is not registered on this instance (engine.Config.Deep.Agents / local.Config.DeepAgents)", def.Agent)
	}
	return nil
}

func (h Host) model(name string) (model.Model, error) {
	if h.Models == nil {
		return provider.Open(name)
	}
	return h.Models(name)
}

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

func (h Host) assemble(def agent.Definition, models []model.Model) (*deep.Harness, error) {
	opts, err := h.options(def, models)
	if err != nil {
		return nil, err
	}
	return deep.NewHarness(models[0], opts...)
}

func (h Host) options(def agent.Definition, models []model.Model) ([]deep.Option, error) {
	if len(models) != 1+len(def.SubAgents) {
		return nil, errors.New("deep: models do not match the definition's sub-agents")
	}
	opts := append([]deep.Option{deep.WithName(def.Name), deep.WithTools(h.Tools...)}, h.Options...)
	if h.AssetRefs != nil {
		refs, err := h.AssetRefs(def)
		if err != nil {
			return nil, err
		}
		if len(refs) > 0 {
			opts = append(opts, deep.WithAssetRefs(refs...))
		}
	}
	if def.Agent != "" {
		opts = append(opts, h.Agents[def.Agent].Options...)
		opts = append(opts, deep.WithName(def.Name))
	}
	if h.Compaction != nil {
		opts = append(opts, hostbridge.WithCompaction(h.Compaction).(deep.Option))
	}
	if h.Sessions != nil {
		opts = append(opts, deep.WithSessionStore(h.Sessions))
	}
	subs := deepOn(def) || slices.Contains(def.Tools, "task")
	if !deepOn(def) {
		opts = append(opts, hostbridge.WithLean().(deep.Option))
		if !subs || !generalOffered(def) {
			opts = append(opts, deep.WithoutGeneralPurpose())
		}
	}
	hosted := h.Children != nil
	for i, sa := range def.SubAgents {
		if !subs {
			break
		}
		if !declared(sa) && generalName(sa.Name) {
			continue
		}
		if sa.Background && len(sa.ResponseSchema) > 0 {
			return nil, fmt.Errorf("deep: async sub-agent %q cannot declare a synchronous task response schema", sa.Name)
		}
		sub := deep.SubAgent{Name: sa.Name, Description: sa.Description, SystemPrompt: sa.SystemPrompt, Model: models[i+1], ResponseSchema: sa.ResponseSchema}
		if hosted && !declared(sa) {
			sub = hostbridge.MarkHostedSubAgent(sub).(deep.SubAgent)
		}
		switch {
		case !sa.Background:
			opts = append(opts, deep.WithSubAgents(sub))
		case h.Background == nil:
			sub = deep.SubAgent{Name: sa.Name, Description: sa.Description, SystemPrompt: sa.SystemPrompt, Model: models[i+1], ResponseSchema: sa.ResponseSchema}
			opts = append(opts, deep.WithAsyncSubAgents(sub))
		default:
			if !declared(sa) {
				opts = append(opts, deep.WithSubAgents(sub))
			}
			name := sa.Name
			opts = append(opts, deep.WithRemoteSubAgents(deep.RemoteSubAgent{Name: sa.Name, Description: sa.Description,
				Agent: engineBackground{runs: h.Background, child: func(scope string) (agent.Definition, bool) { return h.child(def, scope, name) }}}))
		}
	}
	if def.NoGeneralPurpose {
		opts = append(opts, deep.WithoutGeneralPurpose())
	}
	if hosted {
		children := h.Children
		opts = append(opts, deep.WithSubAgentRunner(func(ctx context.Context, c tool.Call, t deep.TaskRequest) (tool.Result, bool) {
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
		opts = append(opts, deep.WithMemory(def.Memory...))
	}
	if len(def.FileTools) > 0 {
		opts = append(opts, deep.WithFileTools(def.FileTools...))
	}
	if h.Skills != nil && slices.Contains(def.Tools, "skill") {
		opts = append(opts, h.skillOptions(def))
	}
	if h.Memory != nil {
		var ts []tool.Tool
		for _, t := range memory.AccessTools(*h.Memory) {
			if slices.Contains(def.Tools, t.Spec().Name) {
				ts = append(ts, t)
			}
		}
		if len(ts) > 0 {
			opts = append(opts, hostbridge.WithMemoryTools(ts).(deep.Option))
		}
	}
	for _, n := range def.Remote {
		r, ok := h.Remote[n]
		if !ok {
			return nil, fmt.Errorf("deep: unknown remote sub-agent %q", n)
		}
		opts = append(opts, deep.WithRemoteSubAgents(r))
	}
	if h.Wake != nil {
		wake := h.Wake
		opts = append(opts, deep.WithWake(func(ctx context.Context, taskID string) { wake(ctx, def, taskID) }, 0))
	}
	if !h.Gates {
		gate := deep.Policy(deep.PolicyConfig{Policy: def.Policy})
		opts = append(opts, deep.WithMiddleware(gate), hostbridge.WithSubAgentMiddleware(gate).(deep.Option))
		if b := def.Normalize().Budget; b != (agent.Budget{}) {
			opts = append(opts, deep.WithMiddleware(deep.Budget(deep.BudgetConfig{MaxTurns: b.MaxTurns,
				MaxInputTokens: int(b.MaxInputTokens), MaxOutputTokens: int(b.MaxOutputTokens), MaxDuration: b.MaxActiveTime})))
		}
	}
	return opts, nil
}

func (h Host) skillOptions(def agent.Definition) deep.Option {
	cat := func(context.Context) *skills.Catalog { return h.Skills(def) }
	var resolve func(string, *agent.Runtime) []tool.Tool
	if h.SkillTools != nil {
		plan := def.Policy.Mode == policy.ModePlan
		resolve = func(pattern string, _ *agent.Runtime) []tool.Tool {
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
	return hostbridge.WithHostSkills(cat, resolve).(deep.Option)
}
