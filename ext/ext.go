package ext

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/tool"
)

// Extension contributes capabilities to a Host. Register is called once
// per load with a Registry scoped to the extension; everything registered
// through it is removed again when the extension unloads (or when Register
// fails).
type Extension interface {
	Name() string
	Register(r *Registry) error
}

// Requirer is an optional Extension interface: the names of extensions
// that must be loaded first (and may not unload while this one is loaded).
type Requirer interface{ Requires() []string }

// Func adapts a function to an Extension.
func Func(name string, register func(r *Registry) error, requires ...string) Extension {
	return funcExt{name: name, register: register, requires: requires}
}

type funcExt struct {
	name     string
	register func(*Registry) error
	requires []string
}

func (f funcExt) Name() string               { return f.name }
func (f funcExt) Register(r *Registry) error { return f.register(r) }
func (f funcExt) Requires() []string         { return f.requires }

// ModelFactory opens a model of a registered provider ("acme:big" → "big").
type ModelFactory func(modelName string) (model.Model, error)

// Command is a host command (a TUI slash command, a CLI subcommand, an RPC
// method) contributed by an extension.
type Command struct {
	Name        string
	Description string
	Run         func(ctx context.Context, args string) (string, error)
}

// Errors reported by Host.
var (
	ErrDuplicate    = errors.New("ext: already registered")
	ErrNotLoaded    = errors.New("ext: extension not loaded")
	ErrRequired     = errors.New("ext: extension is required by another")
	ErrMissingDep   = errors.New("ext: required extension missing")
	ErrCycle        = errors.New("ext: dependency cycle")
	ErrUnknown      = errors.New("ext: unknown")
	errBadExtension = errors.New("ext: invalid extension")
)

type loaded struct {
	ext      Extension
	requires []string
	undo     []func()
}

type promptSection struct {
	owner, name, text string
}

// Host holds loaded extensions and the capabilities they registered. It is
// safe for concurrent use.
type Host struct {
	mu       sync.RWMutex
	version  uint64
	order    []string
	exts     map[string]*loaded
	tools    []owned[tool.Tool]
	mws      []owned[agent.Middleware]
	prompts  []promptSection
	models   map[string]owned[ModelFactory]
	mcatalog map[string]owned[catalog.Model]
	commands map[string]owned[Command]
	events   map[string]EventSpec
	handlers map[string][]handlerEntry
	profile  []Row
	nextID   uint64
}

type owned[T any] struct {
	owner string
	v     T
}

// NewHost returns an empty Host with the built-in event catalog.
func NewHost() *Host {
	h := &Host{
		exts:     map[string]*loaded{},
		models:   map[string]owned[ModelFactory]{},
		mcatalog: map[string]owned[catalog.Model]{},
		commands: map[string]owned[Command]{},
		events:   map[string]EventSpec{},
		handlers: map[string][]handlerEntry{},
	}
	for _, s := range builtinEvents {
		h.events[s.Name] = s
	}
	return h
}

// Version increases on every successful Load and Unload; an application
// that built agents from the Host rebuilds them when it changed.
func (h *Host) Version() uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.version
}

// Loaded lists the loaded extensions in load order.
func (h *Host) Loaded() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return slices.Clone(h.order)
}

// Load registers exts as one batch: dependencies first (Requirer), all or
// nothing — if any Register fails, every registration of the batch is
// undone and the error names the extension.
func (h *Host) Load(exts ...Extension) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	batch := map[string]Extension{}
	for _, e := range exts {
		if e == nil || e.Name() == "" {
			return fmt.Errorf("%w: nil or unnamed", errBadExtension)
		}
		n := e.Name()
		if _, ok := h.exts[n]; ok {
			return fmt.Errorf("%w: extension %q", ErrDuplicate, n)
		}
		if _, ok := batch[n]; ok {
			return fmt.Errorf("%w: extension %q twice in one load", ErrDuplicate, n)
		}
		batch[n] = e
	}
	order, err := h.sortBatch(exts, batch)
	if err != nil {
		return err
	}
	var done []string
	for _, e := range order {
		l := &loaded{ext: e, requires: requiresOf(e)}
		h.exts[e.Name()] = l
		h.order = append(h.order, e.Name())
		done = append(done, e.Name())
		if err := e.Register(&Registry{h: h, l: l}); err != nil {
			for i := len(done) - 1; i >= 0; i-- {
				h.unloadLocked(done[i])
			}
			return fmt.Errorf("ext: load %q: %w", e.Name(), err)
		}
	}
	h.version++
	return nil
}

func requiresOf(e Extension) []string {
	if r, ok := e.(Requirer); ok {
		return slices.Clone(r.Requires())
	}
	return nil
}

// sortBatch orders the batch so every extension follows the ones it
// requires (stable for independent ones).
func (h *Host) sortBatch(exts []Extension, batch map[string]Extension) ([]Extension, error) {
	state := map[string]int{} // 1 visiting, 2 done
	var out []Extension
	var visit func(e Extension, path []string) error
	visit = func(e Extension, path []string) error {
		n := e.Name()
		switch state[n] {
		case 1:
			return fmt.Errorf("%w: %s", ErrCycle, strings.Join(append(path, n), " → "))
		case 2:
			return nil
		}
		state[n] = 1
		for _, dep := range requiresOf(e) {
			if _, ok := h.exts[dep]; ok {
				continue
			}
			d, ok := batch[dep]
			if !ok {
				return fmt.Errorf("%w: %q requires %q", ErrMissingDep, n, dep)
			}
			if err := visit(d, append(path, n)); err != nil {
				return err
			}
		}
		state[n] = 2
		out = append(out, e)
		return nil
	}
	for _, e := range exts {
		if err := visit(e, nil); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Unload removes an extension and everything it registered, newest first.
func (h *Host) Unload(name string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.exts[name]; !ok {
		return fmt.Errorf("%w: %q", ErrNotLoaded, name)
	}
	var by []string
	for _, n := range h.order {
		if slices.Contains(h.exts[n].requires, name) {
			by = append(by, n)
		}
	}
	if len(by) > 0 {
		return fmt.Errorf("%w: %q is required by %s", ErrRequired, name, strings.Join(by, ", "))
	}
	h.unloadLocked(name)
	h.version++
	return nil
}

func (h *Host) unloadLocked(name string) {
	l := h.exts[name]
	for i := len(l.undo) - 1; i >= 0; i-- {
		l.undo[i]()
	}
	delete(h.exts, name)
	h.order = slices.DeleteFunc(h.order, func(n string) bool { return n == name })
}

// Close unloads every extension, dependents first.
func (h *Host) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := len(h.order) - 1; i >= 0; i-- {
		h.unloadLocked(h.order[i])
	}
	h.version++
	return nil
}

// Tools returns the registered tools in registration order.
func (h *Host) Tools() []tool.Tool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]tool.Tool, len(h.tools))
	for i, t := range h.tools {
		out[i] = t.v
	}
	return out
}

// Middleware returns the agent middleware contributed by the Host: the
// event seam ("ext.events", dispatching the built-in agent and capability
// events), one prompt middleware per section, then the registered
// middleware in registration order. Under deep they follow
// deep.WithMiddleware's rules: a name matching a core built-in (todo_list,
// filesystem, subagents, summarization, …) replaces it in place, while a
// name of the tail deep appends after user middleware (skills,
// prompt_caching, memory, human_in_the_loop, …) is refused by
// deep.WithExtensions.
func (h *Host) Middleware() []agent.Middleware {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := []agent.Middleware{&seam{h: h}}
	for _, p := range h.prompts {
		out = append(out, promptMW{name: "ext.prompt." + p.name, text: p.text})
	}
	for _, m := range h.mws {
		out = append(out, m.v)
	}
	return out
}

// Model opens "provider:model" through a registered provider.
func (h *Host) Model(spec string) (model.Model, error) {
	prov, name, ok := strings.Cut(spec, ":")
	if !ok || prov == "" || name == "" {
		return nil, fmt.Errorf("ext: model spec %q: want provider:model", spec)
	}
	h.mu.RLock()
	f, found := h.models[prov]
	h.mu.RUnlock()
	if !found {
		return nil, fmt.Errorf("%w provider %q", ErrUnknown, prov)
	}
	m, err := f.v(name)
	if err != nil {
		return nil, err
	}
	if entry, ok := h.Catalog().Lookup(prov + ":" + name); ok {
		return catalog.Constrain(m, entry), nil
	}
	return m, nil
}

// Providers lists the registered model providers, sorted.
func (h *Host) Providers() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return sortedKeys(h.models)
}

// Catalog returns the default model catalog overlaid with entries
// registered by loaded extensions.
func (h *Host) Catalog() catalog.Catalog {
	h.mu.RLock()
	entries := make([]catalog.Model, 0, len(h.mcatalog))
	for _, owned := range h.mcatalog {
		entries = append(entries, owned.v)
	}
	h.mu.RUnlock()
	custom, err := catalog.New(entries)
	if err != nil {
		return catalog.DefaultCatalog()
	}
	return catalog.Merge(catalog.DefaultCatalog(), custom)
}

// Commands lists the registered commands sorted by name.
func (h *Host) Commands() []Command {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]Command, 0, len(h.commands))
	for _, n := range sortedKeys(h.commands) {
		out = append(out, h.commands[n].v)
	}
	return out
}

// RunCommand runs a registered command.
func (h *Host) RunCommand(ctx context.Context, name, args string) (string, error) {
	h.mu.RLock()
	c, ok := h.commands[name]
	h.mu.RUnlock()
	if !ok {
		return "", fmt.Errorf("%w command %q", ErrUnknown, name)
	}
	return c.v.Run(ctx, args)
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Registry is the view of a Host an extension registers through; every
// registration is undone when the extension unloads.
type Registry struct {
	h *Host
	l *loaded
}

// Name is the registering extension's name.
func (r *Registry) Name() string { return r.l.ext.Name() }

// Host is the Host being loaded into (to dispatch the extension's own
// events from its tools or goroutines).
func (r *Registry) Host() *Host { return r.h }

// OnDispose registers fn to run when the extension unloads (after the
// registrations made later, before the ones made earlier).
func (r *Registry) OnDispose(fn func()) { r.l.undo = append(r.l.undo, fn) }

// Tool registers tools; a name another extension registered is an error.
func (r *Registry) Tool(ts ...tool.Tool) error {
	for _, t := range ts {
		name := t.Spec().Name
		for _, have := range r.h.tools {
			if have.v.Spec().Name == name {
				return fmt.Errorf("%w: tool %q (by %q)", ErrDuplicate, name, have.owner)
			}
		}
		r.h.tools = append(r.h.tools, owned[tool.Tool]{owner: r.Name(), v: t})
		r.OnDispose(func() {
			r.h.tools = slices.DeleteFunc(r.h.tools, func(o owned[tool.Tool]) bool { return o.owner == r.Name() && o.v.Spec().Name == name })
		})
	}
	return nil
}

// Middleware registers agent middleware; names must be unique in the Host.
func (r *Registry) Middleware(ms ...agent.Middleware) error {
	for _, m := range ms {
		name := m.Name()
		if name == seamName || strings.HasPrefix(name, "ext.prompt.") {
			return fmt.Errorf("%w: middleware name %q is reserved", ErrDuplicate, name)
		}
		for _, have := range r.h.mws {
			if have.v.Name() == name {
				return fmt.Errorf("%w: middleware %q (by %q)", ErrDuplicate, name, have.owner)
			}
		}
		r.h.mws = append(r.h.mws, owned[agent.Middleware]{owner: r.Name(), v: m})
		r.OnDispose(func() {
			r.h.mws = slices.DeleteFunc(r.h.mws, func(o owned[agent.Middleware]) bool { return o.owner == r.Name() && o.v.Name() == name })
		})
	}
	return nil
}

// Prompt adds a named system prompt section (sections keep registration
// order and become middleware "ext.prompt.<name>").
func (r *Registry) Prompt(name, text string) error {
	if name == "" {
		return fmt.Errorf("%w: empty prompt section name", errBadExtension)
	}
	for _, p := range r.h.prompts {
		if p.name == name {
			return fmt.Errorf("%w: prompt section %q (by %q)", ErrDuplicate, name, p.owner)
		}
	}
	r.h.prompts = append(r.h.prompts, promptSection{owner: r.Name(), name: name, text: text})
	r.OnDispose(func() {
		r.h.prompts = slices.DeleteFunc(r.h.prompts, func(p promptSection) bool { return p.name == name })
	})
	return nil
}

// Model registers a model provider for Host.Model.
func (r *Registry) Model(provider string, f ModelFactory) error {
	if provider == "" || strings.Contains(provider, ":") || f == nil {
		return fmt.Errorf("%w: model provider %q", errBadExtension, provider)
	}
	return register(r, r.h.models, "model provider", provider, f)
}

// ModelCatalog registers catalog metadata for private or overridden models.
// Entries are removed when the extension unloads and constrain models opened
// through Host.Model.
func (r *Registry) ModelCatalog(entries ...catalog.Model) error {
	if len(entries) == 0 {
		return fmt.Errorf("%w: empty model catalog registration", errBadExtension)
	}
	if _, err := catalog.New(entries); err != nil {
		return err
	}
	registered := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.Provider == "" || entry.ID == "" {
			return fmt.Errorf("%w: catalog entry requires provider and id", errBadExtension)
		}
		key := strings.ToLower(entry.Provider + ":" + entry.ID)
		if have, ok := r.h.mcatalog[key]; ok {
			return fmt.Errorf("%w: model catalog entry %q (by %q)", ErrDuplicate, key, have.owner)
		}
		registered = append(registered, key)
	}
	// Aliases are host-wide lookup names too. catalog.New catches conflicts
	// inside this batch; check already registered entries explicitly so a
	// later extension cannot make the host catalog invalid.
	for _, entry := range entries {
		provider := strings.ToLower(entry.Provider)
		key := strings.ToLower(entry.Provider + ":" + entry.ID)
		aliases := make([]string, 0, len(entry.Aliases))
		for _, alias := range entry.Aliases {
			aliases = append(aliases, strings.ToLower(entry.Provider+":"+alias))
		}
		for existingKey, existing := range r.h.mcatalog {
			if strings.ToLower(existing.v.Provider) != provider {
				continue
			}
			existingAliases := make([]string, 0, len(existing.v.Aliases))
			for _, existingAlias := range existing.v.Aliases {
				existingAliases = append(existingAliases, strings.ToLower(existing.v.Provider+":"+existingAlias))
			}
			for _, existingAlias := range existingAliases {
				if existingAlias == key && existingKey != key {
					return fmt.Errorf("%w: model catalog entry %q shadows an alias (by %q)", ErrDuplicate, key, existing.owner)
				}
			}
			for _, aliasKey := range aliases {
				if aliasKey == existingKey && aliasKey != key {
					return fmt.Errorf("%w: model catalog alias %q shadows a model id (by %q)", ErrDuplicate, aliasKey, existing.owner)
				}
				for _, existingAlias := range existingAliases {
					if existingAlias == aliasKey && existingKey != key {
						return fmt.Errorf("%w: model catalog alias %q (by %q)", ErrDuplicate, aliasKey, existing.owner)
					}
				}
			}
		}
	}
	// Validate the whole batch before mutating the host; a duplicate late in
	// the batch must not leave earlier entries registered after Load rolls
	// the extension back.
	for i, entry := range entries {
		r.h.mcatalog[registered[i]] = owned[catalog.Model]{owner: r.Name(), v: entry}
	}
	r.OnDispose(func() {
		for _, key := range registered {
			delete(r.h.mcatalog, key)
		}
	})
	return nil
}

// Command registers a host command.
func (r *Registry) Command(c Command) error {
	if c.Name == "" || c.Run == nil {
		return fmt.Errorf("%w: command needs a name and Run", errBadExtension)
	}
	return register(r, r.h.commands, "command", c.Name, c)
}

func register[V any](r *Registry, m map[string]owned[V], kind, key string, v V) error {
	if have, ok := m[key]; ok {
		return fmt.Errorf("%w: %s %q (by %q)", ErrDuplicate, kind, key, have.owner)
	}
	m[key] = owned[V]{owner: r.Name(), v: v}
	r.OnDispose(func() { delete(m, key) })
	return nil
}
