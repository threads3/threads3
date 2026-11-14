package govern

import (
	"bytes"
	"encoding/json"
	"github.com/threads3/framework/i18n"
	"sort"
	"sync"

	"github.com/threads3/framework/agentkit"
)

// CustomEntry registers a user-defined Go middleware factory so it can
// be configured declaratively in govern.Config (JSON / platform UI /
// general-agent settings) alongside the built-ins.
type CustomEntry struct {
	Name        string          `json:"name"`
	Title       string          `json:"title"`
	Hook        string          `json:"hook"` // before_agent | before_model | after_model | before_tool_call | wrap_tool_call | after_tool_call | after_agent
	Description string          `json:"description,omitempty"`
	Caps        []string        `json:"caps,omitempty"`
	Default     json.RawMessage `json:"default,omitempty"`
	// Permissions the middleware exercises through the engine (checked
	// against a config's grant, see Config.CheckPermissions).
	Permissions []agentkit.Permission                                                `json:"permissions,omitempty"`
	Build       func(raw json.RawMessage, env BuildEnv) (agentkit.Middleware, error) `json:"-"`
}

// CustomConfig is one declarative invocation of a registered custom middleware.
type CustomConfig struct {
	Name   string          `json:"name"`
	Config json.RawMessage `json:"config,omitempty"`
	// Place overrides the middleware's own placement in the chain
	// (phase + after/before names); nil keeps it (unplaced = last).
	Place *agentkit.Placement `json:"place,omitempty"`
}

var (
	regMu sync.RWMutex
	reg   = map[string]CustomEntry{}
)

// Register adds or replaces a custom middleware factory in the process-wide registry.
func Register(e CustomEntry) {
	if e.Name == "" || e.Build == nil {
		panic("govern.Register: Name and Build are required")
	}
	if e.Title == "" {
		e.Title = e.Name
	}
	if e.Hook == "" {
		e.Hook = "before_model"
	}
	if len(e.Default) == 0 {
		e.Default = json.RawMessage(`{}`)
	}
	regMu.Lock()
	reg[e.Name] = e
	regMu.Unlock()
}

// RegisterTyped registers a typed custom middleware whose JSON config is
// strictly decoded into Cfg before calling build.
func RegisterTyped[Cfg any](name, title, hook, desc string, defaultCfg Cfg, caps []string, build func(cfg Cfg, env BuildEnv) (agentkit.Middleware, error)) {
	dflt, _ := json.Marshal(defaultCfg)
	Register(CustomEntry{
		Name:        name,
		Title:       title,
		Hook:        hook,
		Description: desc,
		Caps:        caps,
		Default:     dflt,
		Build: func(raw json.RawMessage, env BuildEnv) (agentkit.Middleware, error) {
			cfg := defaultCfg
			if len(bytes.TrimSpace(raw)) > 0 {
				dec := json.NewDecoder(bytes.NewReader(raw))
				dec.DisallowUnknownFields()
				if err := dec.Decode(&cfg); err != nil {
					return nil, i18n.Errorf("custom middleware %q config: %w", name, err)
				}
			}
			return build(cfg, env)
		},
	})
}

// Unregister removes a custom middleware from the registry (for tests).
func Unregister(name string) {
	regMu.Lock()
	delete(reg, name)
	regMu.Unlock()
}

// Lookup returns a registered custom middleware by name.
func Lookup(name string) (CustomEntry, bool) {
	regMu.RLock()
	e, ok := reg[name]
	regMu.RUnlock()
	return e, ok
}

// Registered returns all registered custom middleware sorted by name.
func Registered() []CustomEntry {
	regMu.RLock()
	out := make([]CustomEntry, 0, len(reg))
	for _, e := range reg {
		out = append(out, e)
	}
	regMu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
