package deep

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/tool"
)

// Profile tunes the deep harness for a provider or model (Deep Agents'
// harness profiles): applied whenever a matching model is selected,
// without changing the agent's code.
type Profile struct {
	// PromptSuffix is appended to the system prompt.
	PromptSuffix string `json:"prompt_suffix,omitempty"`
	// ToolDescriptions replace tool descriptions by tool name.
	ToolDescriptions map[string]string `json:"tool_descriptions,omitempty"`
	// ExcludedTools are hidden from the model.
	ExcludedTools []string `json:"excluded_tools,omitempty"`
	// ExcludedMiddleware are removed from the stack by name (the
	// filesystem cannot be removed; hide its tools instead).
	ExcludedMiddleware []string `json:"excluded_middleware,omitempty"`
	// Middleware is added after the caller's middleware.
	Middleware []agent.Middleware `json:"-"`
	// NoGeneralPurpose drops the default general-purpose sub-agent.
	NoGeneralPurpose bool `json:"no_general_purpose,omitempty"`
	// BaseSystemPrompt: for the main agent, instructions after the
	// caller's system prompt; for a declarative sub-agent (whose model
	// selects the profile), its system prompt instead of the authored one.
	BaseSystemPrompt string `json:"base_system_prompt,omitempty"`
	// GeneralPurpose re-describes or re-prompts the general-purpose
	// sub-agent (its SystemPrompt wins over BaseSystemPrompt there).
	GeneralPurpose *GeneralPurposeProfile `json:"general_purpose,omitempty"`
	// Settings are default model parameters (Deep Agents' provider
	// profiles: temperature, reasoning effort, max tokens, options),
	// applied per call where the request leaves a field unset.
	Settings *ProfileSettings `json:"settings,omitempty"`
}

// GeneralPurposeProfile tunes the general-purpose sub-agent.
type GeneralPurposeProfile struct {
	Description  string `json:"description,omitempty"`
	SystemPrompt string `json:"system_prompt,omitempty"`
}

// ProfileSettings are a profile's default model parameters.
type ProfileSettings struct {
	MaxOutputTokens int                        `json:"max_output_tokens,omitempty"`
	Temperature     *float64                   `json:"temperature,omitempty"`
	TopP            *float64                   `json:"top_p,omitempty"`
	Thinking        *model.Thinking            `json:"thinking,omitempty"`
	Options         map[string]json.RawMessage `json:"options,omitempty"`
}

// merged is s with own's set fields on top.
func (s *ProfileSettings) merged(own *ProfileSettings) *ProfileSettings {
	switch {
	case s == nil:
		return own
	case own == nil:
		return s
	}
	out := *s
	if own.MaxOutputTokens > 0 {
		out.MaxOutputTokens = own.MaxOutputTokens
	}
	if own.Temperature != nil {
		out.Temperature = own.Temperature
	}
	if own.TopP != nil {
		out.TopP = own.TopP
	}
	if own.Thinking != nil {
		out.Thinking = own.Thinking
	}
	out.Options = maps.Clone(s.Options)
	if out.Options == nil && own.Options != nil {
		out.Options = map[string]json.RawMessage{}
	}
	maps.Copy(out.Options, own.Options)
	return &out
}

// fill sets the request's unset parameters from s.
func (s *ProfileSettings) fill(r *agent.ModelRequest) {
	if s == nil {
		return
	}
	if r.MaxOutputTokens <= 0 {
		r.MaxOutputTokens = s.MaxOutputTokens
	}
	if r.Temperature == nil {
		r.Temperature = s.Temperature
	}
	if r.TopP == nil {
		r.TopP = s.TopP
	}
	if r.Thinking == nil {
		r.Thinking = s.Thinking
	}
	if len(s.Options) > 0 {
		opts := maps.Clone(s.Options)
		maps.Copy(opts, r.Options)
		r.Options = opts
	}
}

// Profiles is a profile registry. The package-level functions use one
// shared by the process; WithProfiles gives an agent its own, so agents
// of different products in one process do not see each other's.
type Profiles struct {
	mu sync.RWMutex
	m  map[string]Profile
}

// NewProfiles returns an empty registry.
func NewProfiles() *Profiles { return &Profiles{m: map[string]Profile{}} }

// defaultProfiles backs RegisterProfile / LoadProfiles / ProfileFor.
var defaultProfiles = NewProfiles()

// Register registers p under "provider" or "provider:model"
// (provider as model.Info reports it, e.g. "anthropic:claude-sonnet-4-5").
// A model's profile is its provider's merged with its own: lists are
// joined, maps and the suffix of the model profile win per key.
func (ps *Profiles) Register(key string, p Profile) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.m[key] = p
}

// Load registers profiles from JSON: {"key": {profile}, ...}.
func (ps *Profiles) Load(r io.Reader) error {
	var m map[string]Profile
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return fmt.Errorf("deep: profiles: %w", err)
	}
	for k, p := range m {
		ps.Register(k, p)
	}
	return nil
}

// For returns the merged profile for m (zero when none).
func (ps *Profiles) For(m model.Model) Profile {
	info := m.Info()
	ps.mu.RLock()
	prov, okp := ps.m[info.Provider]
	own, oko := ps.m[info.Provider+":"+info.Model]
	ps.mu.RUnlock()
	switch {
	case !okp:
		return own
	case !oko:
		return prov
	}
	out := prov
	if own.PromptSuffix != "" {
		out.PromptSuffix = own.PromptSuffix
	}
	out.ToolDescriptions = maps.Clone(prov.ToolDescriptions)
	if out.ToolDescriptions == nil {
		out.ToolDescriptions = map[string]string{}
	}
	maps.Copy(out.ToolDescriptions, own.ToolDescriptions)
	out.ExcludedTools = append(slices.Clone(prov.ExcludedTools), own.ExcludedTools...)
	out.ExcludedMiddleware = append(slices.Clone(prov.ExcludedMiddleware), own.ExcludedMiddleware...)
	out.Middleware = append(slices.Clone(prov.Middleware), own.Middleware...)
	out.NoGeneralPurpose = prov.NoGeneralPurpose || own.NoGeneralPurpose
	if own.BaseSystemPrompt != "" {
		out.BaseSystemPrompt = own.BaseSystemPrompt
	}
	if own.GeneralPurpose != nil {
		out.GeneralPurpose = own.GeneralPurpose
	}
	out.Settings = prov.Settings.merged(own.Settings)
	return out
}

// RegisterProfile registers p in the process-wide registry (see
// Profiles.Register).
func RegisterProfile(key string, p Profile) { defaultProfiles.Register(key, p) }

// LoadProfiles loads JSON profiles into the process-wide registry.
func LoadProfiles(r io.Reader) error { return defaultProfiles.Load(r) }

// ProfileFor returns m's merged profile from the process-wide registry.
func ProfileFor(m model.Model) Profile { return defaultProfiles.For(m) }

func (p Profile) empty() bool {
	return p.PromptSuffix == "" && len(p.ToolDescriptions) == 0 && len(p.ExcludedTools) == 0 && p.Settings == nil
}

// describedTool overrides a tool's description.
type describedTool struct {
	tool.Tool
	desc string
}

func (t describedTool) Spec() tool.Spec { s := t.Tool.Spec(); s.Description = t.desc; return s }

// profileMiddleware applies the request side of a profile.
func profileMiddleware(p Profile) agent.Middleware {
	return agent.MiddlewareFuncs("harness_profile", agent.MiddlewareOptions{WrapModel: func(next agent.ModelHandler) agent.ModelHandler {
		return func(ctx context.Context, r *agent.ModelRequest) (*agent.ModelResponse, error) {
			cp := *r
			p.Settings.fill(&cp)
			if p.PromptSuffix != "" {
				cp.System = strings.TrimSpace(cp.System + "\n\n" + p.PromptSuffix)
			}
			cp.Tools = nil
			for _, t := range r.Tools {
				if slices.Contains(p.ExcludedTools, t.Name) {
					continue
				}
				if d, ok := p.ToolDescriptions[t.Name]; ok {
					t.Description = d
				}
				cp.Tools = append(cp.Tools, t)
			}
			return next(ctx, &cp)
		}
	}})
}

// applyProfile removes excluded middleware (never the filesystem) and adds
// the profile's own.
func applyProfile(p Profile, stack []agent.Middleware) []agent.Middleware {
	out := slices.DeleteFunc(slices.Clone(stack), func(mw agent.Middleware) bool {
		return mw.Name() != NameFilesystem && slices.Contains(p.ExcludedMiddleware, mw.Name())
	})
	out = mergeByName(out, p.Middleware)
	if !p.empty() {
		out = append(out, profileMiddleware(p))
	}
	return out
}
