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

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/tool"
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
	Middleware []agentkit.Middleware `json:"-"`
	// NoGeneralPurpose drops the default general-purpose sub-agent.
	NoGeneralPurpose bool `json:"no_general_purpose,omitempty"`
}

var (
	profilesMu sync.RWMutex
	profiles   = map[string]Profile{}
)

// RegisterProfile registers p under "provider" or "provider:model"
// (provider as model.Info reports it, e.g. "anthropic:claude-sonnet-4-5").
// A model's profile is its provider's merged with its own: lists are
// joined, maps and the suffix of the model profile win per key.
func RegisterProfile(key string, p Profile) {
	profilesMu.Lock()
	defer profilesMu.Unlock()
	profiles[key] = p
}

// LoadProfiles registers profiles from JSON: {"key": {profile}, ...}.
func LoadProfiles(r io.Reader) error {
	var m map[string]Profile
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return fmt.Errorf("deep: profiles: %w", err)
	}
	for k, p := range m {
		RegisterProfile(k, p)
	}
	return nil
}

// ProfileFor returns the merged profile for m (zero when none).
func ProfileFor(m model.Model) Profile {
	info := m.Info()
	profilesMu.RLock()
	prov, okp := profiles[info.Provider]
	own, oko := profiles[info.Provider+":"+info.Model]
	profilesMu.RUnlock()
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
	return out
}

func (p Profile) empty() bool {
	return p.PromptSuffix == "" && len(p.ToolDescriptions) == 0 && len(p.ExcludedTools) == 0
}

// describedTool overrides a tool's description.
type describedTool struct {
	tool.Tool
	desc string
}

func (t describedTool) Spec() tool.Spec { s := t.Tool.Spec(); s.Description = t.desc; return s }

// profileMiddleware applies the request side of a profile.
func profileMiddleware(p Profile) agentkit.Middleware {
	return agentkit.WrapModelCall("harness_profile", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		cp := *r
		if p.PromptSuffix != "" {
			cp.System = strings.TrimSpace(cp.System + "\n\n" + p.PromptSuffix)
		}
		cp.Tools = nil
		for _, t := range r.Tools {
			name := t.Spec().Name
			if slices.Contains(p.ExcludedTools, name) {
				continue
			}
			if d, ok := p.ToolDescriptions[name]; ok {
				t = describedTool{t, d}
			}
			cp.Tools = append(cp.Tools, t)
		}
		return next(ctx, &cp)
	})
}

// applyProfile removes excluded middleware (never the filesystem) and adds
// the profile's own.
func applyProfile(p Profile, stack []agentkit.Middleware) []agentkit.Middleware {
	out := slices.DeleteFunc(slices.Clone(stack), func(mw agentkit.Middleware) bool {
		return mw.Name() != NameFilesystem && slices.Contains(p.ExcludedMiddleware, mw.Name())
	})
	out = mergeByName(out, p.Middleware)
	if !p.empty() {
		out = append(out, profileMiddleware(p))
	}
	return out
}
