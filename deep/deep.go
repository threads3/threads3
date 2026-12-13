// Package deep builds a full-featured agent in one call (Deep Agents'
// create_deep_agent): planning, a file system, sub-agents, history
// summarization, skills, memory and human approval, on the durable
// session log (in-memory by default; pass WithSessionStore for durable
// threads on SQLite, PostgreSQL or MySQL).
//
//	a, err := deep.Open("anthropic:claude-sonnet-4-5",
//		deep.WithSystemPrompt("You are a research assistant."),
//		deep.WithTools(search),
//		deep.WithInterruptOn("send_email"))
//	defer a.Close()
//	answer, err := a.Run(ctx, "Write a report on ...")
//
// API keys come from environment variables (deep.Open) or from your code
// (provider.OpenWith, then deep.New).
//
// # Storage
//
// Threads run on in-memory session logs by default (no database driver
// is linked into the main module). Pass WithSessionStore for durable
// threads: log.NewJSONL for zero-dependency files, or log.NewSQL
// bridged from the integrations/store/* sub-modules (SQLite, PostgreSQL
// or MySQL) — the leases then carry WithMultitask across replicas.
//
// # Applications and hosts
//
// Applications need New / Open, the With… options, SubAgent, the file
// backends and the event and approval helpers. Hosts can use package
// deep/host to assemble serializable agent.Definition values into harnesses.
package deep

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/assets/agentmw"
	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/kv"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/mcp"
	"github.com/threads3/threads3/mcp/mcptool"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/skills"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/vault"
)

// Agent is a deep agent; it embeds the agent.Agent API (Invoke, Stream,
// Run, Resume, Reconcile, Entries). Close it to release owned resources.
// It is safe for concurrent use: share one agent across requests, one
// thread per conversation.
type Agent struct {
	*agent.Agent
	closer     io.Closer
	chain      []ChainEntry
	extensions *ext.Host
}

// Close releases resources owned by the agent (a registered default
// file store or MCP connections; no-op otherwise).
// DevExtensions returns a diagnostic snapshot of the extension Host used
// to build this agent, or nil when the agent has none. x/serve discovers
// this method structurally for its dev UI without importing deep.
func (a *Agent) DevExtensions() (ext.Snapshot, bool) {
	if a == nil || a.extensions == nil {
		return ext.Snapshot{}, false
	}
	return a.extensions.Snapshot(), true
}

func (a *Agent) Close() error {
	if a.closer != nil {
		return a.closer.Close()
	}
	return nil
}

// Option configures New.
type Option func(*config) error

type config struct {
	profiles      *Profiles // nil = the process-wide registry
	extensions    *ext.Host
	name          string
	system        string
	tools         []tool.Tool
	middleware    []agent.Middleware
	subMW         []agent.Middleware // withSubAgentMiddleware
	subagents     []SubAgent
	async         []AsyncSubAgent
	remote        []RemoteSubAgent
	mcp           []mcp.ServerConfig
	wake          func(ctx context.Context, taskID string)
	wakePoll      time.Duration
	maxRunning    int
	kv            kv.Store
	vault         vault.Vault
	interp        Interpreter
	noGeneral     bool
	skills        []string
	blobRoot      string // WithBinaryOffload
	skillTools    []tool.Tool
	skillRes      func(string, *agent.Runtime) []tool.Tool
	skillBackend  Backend
	skillCat      func(context.Context) *skills.Catalog // Host.Skills
	skillGate     bool
	memTools      []tool.Tool // Host.Memory
	memory        []string
	backend       Backend
	permissions   []Permission
	fileTools     []string
	fsCfg         *FilesystemConfig
	interruptOn   map[string]InterruptConfig
	sessions      log.Store
	summary       SummarizationConfig
	noSummary     bool
	promptCaching string
	compaction    agent.Middleware // Host.Compaction: replaces deep's context management
	without       []string
	runner        SubAgentRunner
	lean          bool // withLean
	dialect       string
	workdir       string
	extra         []AgentOption
	durability    durable.Durability
	multitask     durable.Multitask
	output        *agent.OutputSpec
	requestLog    bool
}

// WithName names the agent.
func WithName(n string) Option { return func(c *config) error { c.name = n; return nil } }

// WithSystemPrompt sets the agent's own instructions (the built-in
// middleware add their sections after it).
func WithSystemPrompt(p string) Option { return func(c *config) error { c.system = p; return nil } }

// WithTools adds tools (sub-agents without their own get them too).
func WithTools(ts ...tool.Tool) Option {
	return func(c *config) error { c.tools = append(c.tools, ts...); return nil }
}

// WithMiddleware adds middleware; one named like a built-in (NameTodoList,
// NameFilesystem, …) replaces it in place, the others run after the
// built-in core and before skills, memory and approvals.
func WithMiddleware(ms ...agent.Middleware) Option {
	return func(c *config) error { c.middleware = append(c.middleware, ms...); return nil }
}

// WithAssetRefs records digest-pinned asset refs on every successful model response of
// the agent and its in-process sub-agents. Resolve labels to exact refs
// before assembling the agent.
func WithAssetRefs(refs ...assets.Ref) Option {
	return func(c *config) error {
		if err := agentmw.ValidateRefs(refs); err != nil {
			return err
		}
		mw := agentmw.New(refs...)
		c.middleware = mergeByName(c.middleware, []agent.Middleware{mw})
		c.subMW = mergeByName(c.subMW, []agent.Middleware{mw})
		return nil
	}
}

// WithSubAgents adds specialists for the `task` tool.
func WithSubAgents(ss ...SubAgent) Option {
	return func(c *config) error { c.subagents = append(c.subagents, ss...); return nil }
}

// WithAsyncSubAgents adds background specialists the agent starts with
// start_async_task and follows with check / update / cancel / list
// (Deep Agents' async subagents). Tasks run in this process on threads of
// the agent's thread-log store; finished ones are reported at the start of
// the next run.
func WithAsyncSubAgents(ss ...AsyncSubAgent) Option {
	return func(c *config) error { c.async = append(c.async, ss...); return nil }
}

// WithoutGeneralPurpose drops the default general-purpose sub-agent.
func WithoutGeneralPurpose() Option { return func(c *config) error { c.noGeneral = true; return nil } }

// WithSkills loads SKILL.md skills from dirs (each dir/*/SKILL.md).
func WithSkills(dirs ...string) Option {
	return func(c *config) error { c.skills = append(c.skills, dirs...); return nil }
}

// WithSkillCatalog adds a host-provided skill catalog. The function is
// called in the caller's context whenever the model or a skill tool needs
// the current catalog.
func WithSkillCatalog(cat func(context.Context) *skills.Catalog) Option {
	return func(c *config) error { c.skillCat = cat; return nil }
}

// WithSkillTools adds skill tools: a tool a skill lists in include_tools
// is offered only after the agent read that skill (SkillsConfig.Tools).
func WithSkillTools(ts ...tool.Tool) Option {
	return func(c *config) error { c.skillTools = append(c.skillTools, ts...); return nil }
}

// WithSkillToolResolver maps the include_tools names of read skills to
// tools at run time (SkillsConfig.Resolve).
func WithSkillToolResolver(fn func(name string, rt *agent.Runtime) []tool.Tool) Option {
	return func(c *config) error { c.skillRes = fn; return nil }
}

// WithMemory injects AGENTS.md-style files into every model call.
func WithMemory(paths ...string) Option {
	return func(c *config) error { c.memory = append(c.memory, paths...); return nil }
}

// WithBackend picks where the file tools keep files (default StateBackend).
func WithBackend(b Backend) Option { return func(c *config) error { c.backend = b; return nil } }

// WithProfiles uses ps instead of the process-wide profile registry
// (RegisterProfile), so agents in one process keep separate profiles.
func WithProfiles(ps *Profiles) Option { return func(c *config) error { c.profiles = ps; return nil } }

// WithPermissions sets filesystem permission rules (first match decides,
// default allow): e.g. Deny(Write, "/**") for a read-only agent, or
// Allow(ReadWrite, "/workspace/**") then Deny(ReadWrite, "/**").
func WithPermissions(rules ...Permission) Option {
	return func(c *config) error { c.permissions = append(c.permissions, rules...); return nil }
}

// WithSubAgentRunner runs task() sub-agents through r (falling back to
// child threads for those r does not handle).
func WithSubAgentRunner(r SubAgentRunner) Option {
	return func(c *config) error { c.runner = r; return nil }
}

// WithoutMiddleware drops built-in middleware by name (never the
// filesystem): a host providing todos or sub-agents itself.
func WithoutMiddleware(names ...string) Option {
	return func(c *config) error { c.without = append(c.without, names...); return nil }
}

// WithFileToolDialect names the file tools and their arguments
// (DialectDeepAgents default, DialectCoding = the engine's coding names).
func WithFileToolDialect(d string) Option { return func(c *config) error { c.dialect = d; return nil } }

// WithFileTools restricts the file tools offered (read_file is always
// kept; see FileTools).
func WithFileTools(names ...string) Option {
	return func(c *config) error { c.fileTools = names; return nil }
}

// WithFilesystem replaces the whole filesystem configuration (backend,
// tools, permissions, offloading).
func WithFilesystem(fc FilesystemConfig) Option {
	return func(c *config) error { c.fsCfg = &fc; return nil }
}

// filesystemConfig resolves the effective filesystem configuration once, so
// the main agent and per-sub-agent variants cannot accidentally drop fallback
// fields while rebuilding it. WithFilesystem replaces the whole base config,
// but an unset dialect still falls back to WithFileToolDialect; without
// WithFilesystem the simpler WithBackend/WithPermissions/WithFileTools and
// binary-offload options compose the base config.
func (c *config) filesystemConfig() FilesystemConfig {
	if c.fsCfg != nil {
		fc := *c.fsCfg
		if fc.Dialect == "" {
			fc.Dialect = c.dialect
		}
		if fc.Backend == nil {
			fc.Backend = StateBackend()
		}
		return fc
	}
	return FilesystemConfig{Backend: cmp.Or(c.backend, StateBackend()), Tools: c.fileTools, Permissions: c.permissions, Dialect: c.dialect,
		OffloadBinary: c.blobRoot != "", BlobRoot: c.blobRoot}
}

func (c *config) filesystem() agent.Middleware {
	return Filesystem(c.filesystemConfig())
}

// WithBinaryOffload keeps images, PDFs, audio and video out of the
// message history: they are stored under root ("" = /blobs) in the file
// backend and read back per model call (FilesystemConfig.OffloadBinary).
// Route root to durable storage when the default backend is StateBackend.
func WithBinaryOffload(root string) Option {
	return func(c *config) error { c.blobRoot = cmp.Or(root, "/blobs"); return nil }
}

// WithInterruptOn pauses these tools (names or globs) for approval.
func WithInterruptOn(tools ...string) Option {
	return func(c *config) error {
		if c.interruptOn == nil {
			c.interruptOn = map[string]InterruptConfig{}
		}
		for _, t := range tools {
			c.interruptOn[t] = InterruptConfig{}
		}
		return nil
	}
}

// WithInterruptConfig pauses tools with per-tool settings.
func WithInterruptConfig(rules map[string]InterruptConfig) Option {
	return func(c *config) error {
		if c.interruptOn == nil {
			c.interruptOn = map[string]InterruptConfig{}
		}
		for k, v := range rules {
			c.interruptOn[k] = v
		}
		return nil
	}
}

// WithMCPServers connects to MCP servers (stdio or Streamable HTTP) when
// the agent is built (30 s per server) and offers their tools like
// WithTools; Close disconnects them. Effects follow each ServerConfig
// (default external_write, so approvals and policies apply). To bound the
// connection by your own context, connect with mcp.Connect and pass
// mcptool.FromServer's tools to WithTools instead.
func WithMCPServers(servers ...mcp.ServerConfig) Option {
	return func(c *config) error { c.mcp = append(c.mcp, servers...); return nil }
}

// WithSessionStore sets the session-log store the agent's threads — and
// its sub-agents' — run on one thread log per
// thread holds the conversation as Message entries and the execution
// records, so a thread resumes from the log alone and log.Load shows
// it as the model sees it. Default: an in-memory store; use
// log.NewJSONL(dir) for zero-dependency file persistence or
// log.NewSQL for a database.
func WithSessionStore(st log.Store) Option {
	return func(c *config) error { c.sessions = st; return nil }
}

// WithKVStore gives the agent and its sub-agents a long-term store shared
// across threads (LangChain's store=): agent Runtime.Store, used by
// StoreBackend and memory.
func WithKVStore(kv kv.Store) Option { return func(c *config) error { c.kv = kv; return nil } }

// WithVault enables {{secret:name}} substitution at the tool boundary and exact-value redaction
// at the durable tool execution boundary of the agent and its in-process
// sub-agents.
func WithVault(v vault.Vault) Option { return func(c *config) error { c.vault = v; return nil } }

// WithMultitask sets what an Invoke on a thread that is already running
// does: wait for it (durable.MultitaskEnqueue, default) or fail with
// durable.ErrThreadBusy (durable.MultitaskReject) — LangGraph's deployment
// "double texting" strategies, in the library.
func WithMultitask(s durable.Multitask) Option {
	return func(c *config) error { c.multitask = s; return nil }
}

// WithRequestLog records raw model requests and replies in the thread log.
func WithRequestLog() Option {
	return func(c *config) error {
		c.requestLog = true
		return nil
	}
}

// WithDurability sets when the agent's steps reach durable storage.
func WithDurability(d durable.Durability) Option {
	return func(c *config) error { c.durability = d; return nil }
}

// WithSummarization tunes history summarization.
func WithSummarization(s SummarizationConfig) Option {
	return func(c *config) error { c.summary = s; return nil }
}

// WithoutSummarization drops the main agent's context management (a host
// managing the context itself; deep/host.Host.Compaction installs the host's
// in its place); sub-agents keep theirs.
func WithoutSummarization() Option { return func(c *config) error { c.noSummary = true; return nil } }

// WithAgentOptions passes low-level agent configuration hooks through.
// Prefer declarative deep options when one exists.
func WithAgentOptions(opts ...AgentOption) Option {
	return func(c *config) error { c.extra = append(c.extra, opts...); return nil }
}

// WithWorkdir sets the workspace directory of the agent and its sub-agents.
// Relative-path coding tools resolve inside it.
func WithWorkdir(dir string) Option {
	return func(c *config) error { c.workdir = filepath.Clean(dir); return nil }
}

// WithSubAgentMiddleware adds middleware to sub-agents without adding it to
// the main agent. Use it for policy that must govern delegated work too.
func WithSubAgentMiddleware(ms ...agent.Middleware) Option {
	return func(c *config) error { c.subMW = append(slices.Clone(c.subMW), ms...); return nil }
}

// WithOutput asks for a structured answer of type T (read it with
// deep.Output[T]).
func WithOutput[T any]() Option {
	return func(c *config) error {
		c.output = &agent.OutputSpec{Schema: tool.SchemaOf(reflect.New(reflect.TypeFor[T]()).Elem().Interface())}
		return nil
	}
}

// Open resolves a "provider:model" string (e.g. "anthropic:claude-sonnet-4-5",
// "openai:gpt-5", "openrouter:vendor/model"; "" = from the environment)
// and builds the agent.
func Open(modelSpec string, opts ...Option) (*Agent, error) {
	m, err := provider.Open(modelSpec)
	if err != nil {
		return nil, err
	}
	return New(m, opts...)
}

// OpenWith resolves modelSpec using explicit provider options (per-tenant
// APIKey, BaseURL, custom HTTPClient or Getenv) instead of process
// environment variables, and builds the agent.
func OpenWith(modelSpec string, pOpts ProviderOptions, opts ...Option) (*Agent, error) {
	m, err := provider.OpenWith(modelSpec, pOpts)
	if err != nil {
		return nil, err
	}
	return New(m, opts...)
}

// Harness is a deep agent's harness without the agent: its middleware
// stack (todo list, filesystem, sub-agents, summarization, skills,
// memory, ...) plus the configured tools and system prompt. Hosts that run
// their own agent loop (the engine: engine.Config.DefinitionAgentMiddleware)
// use it to serve deep agents; New builds an agent on it.
type Harness struct {
	Middleware []agent.Middleware
	Tools      []tool.Tool
	System     string
	Name       string
	closer     interface{ Close() error }
}

// Close releases the harness' thread store (sub-agent threads).
func (h *Harness) Close() error {
	if h == nil || h.closer == nil {
		return nil
	}
	return h.closer.Close()
}

// New builds a deep agent around m.
func New(m model.Model, opts ...Option) (*Agent, error) {
	cfg, h, err := buildHarness(m, opts...)
	if err != nil {
		return nil, err
	}
	out := &Agent{closer: h.closer, extensions: cfg.extensions}
	for _, mw := range h.Middleware {
		out.chain = append(out.chain, ChainEntry{Name: mw.Name()})
	}
	acfg := agent.Config{Name: cfg.name, SystemPrompt: cfg.system, Model: m, Tools: cfg.tools,
		Middleware: h.Middleware, Store: cmp.Or(cfg.sessions, log.NewMemory()), KV: cfg.kv, Vault: cfg.vault, Workdir: cfg.workdir,
		Durability: cfg.durability, Multitask: cfg.multitask, Output: cfg.output, RequestLog: cfg.requestLog}
	for _, opt := range cfg.extra {
		opt(&acfg)
	}
	a, err := agent.New(acfg)
	if err != nil {
		out.Close()
		return nil, err
	}
	out.Agent = a
	return out, nil
}

// NewHarness builds the harness of a deep agent around m (see Harness).
// Sub-agents run on the configured session store (WithSessionStore,
// default in-memory); Close releases owned resources.
func NewHarness(m model.Model, opts ...Option) (*Harness, error) {
	_, h, err := buildHarness(m, opts...)
	return h, err
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }

// closeAll closes in reverse order.
type closeAll []func() error

func (c closeAll) Close() error {
	var errs []error
	for i := len(c) - 1; i >= 0; i-- {
		errs = append(errs, c[i]())
	}
	return errors.Join(errs...)
}

func inheritedSubAgentMiddleware(existing, inherited []agent.Middleware) []agent.Middleware {
	out := slices.Clone(inherited)
	for i, mw := range out {
		refs := agentmw.Refs(mw)
		if refs == nil {
			continue
		}
		for _, current := range existing {
			if current.Name() != mw.Name() {
				continue
			}
			if currentRefs := agentmw.Refs(current); currentRefs != nil {
				out[i] = agentmw.New(append(slices.Clone(currentRefs), refs...)...)
			}
			break
		}
	}
	return out
}

func buildHarness(m model.Model, opts ...Option) (config, *Harness, error) {
	if m == nil {
		return config{}, nil, errors.New("deep: nil model")
	}
	cfg := config{name: "deep-agent", backend: StateBackend(), multitask: durable.MultitaskEnqueue}
	for _, o := range opts {
		if err := o(&cfg); err != nil {
			return cfg, nil, err
		}
	}
	out := &Harness{Name: cfg.name, System: cfg.system}
	var closers closeAll
	out.closer = closerFunc(func() error { return closers.Close() })
	for _, sc := range cfg.mcp {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		srv, err := mcp.Connect(cctx, sc, mcp.Options{})
		cancel()
		if err != nil {
			closers.Close()
			return cfg, nil, fmt.Errorf("deep: MCP server %s: %w", sc.Name, err)
		}
		closers = append(closers, func() error { srv.Close(); return nil })
		cfg.tools = append(cfg.tools, mcptool.FromServer(srv)...)
	}
	out.Tools = slices.Clone(cfg.tools)
	subs := &subAgents{runner: cfg.runner, hosted: map[string]bool{}, agents: map[string]*agent.Agent{}, funcs: map[string]func(context.Context, string, string) (string, error){}, schemas: map[string]json.RawMessage{}}
	specs := slices.Clone(cfg.subagents)
	ps := cfg.profiles
	if ps == nil {
		ps = defaultProfiles
	}
	prof := ps.For(m)
	if prof.BaseSystemPrompt != "" {
		cfg.system = strings.TrimSpace(cfg.system + "\n\n" + prof.BaseSystemPrompt)
		out.System = cfg.system
	}
	gp := SubAgent{Name: GeneralPurpose,
		Description:  "General-purpose agent with the same tools as you, for research and multi-step work that would clutter your context.",
		SystemPrompt: GeneralPrompt}
	if g := prof.GeneralPurpose; g != nil {
		gp.Description, gp.SystemPrompt = cmp.Or(g.Description, gp.Description), cmp.Or(g.SystemPrompt, gp.SystemPrompt)
	}
	if i := slices.IndexFunc(specs, func(s SubAgent) bool { return s.Name == GeneralPurpose }); i >= 0 {
		// A general-purpose entry is a partial customization of the built-in
		// specialist, not necessarily a replacement of every instruction. This
		// matters for declarations that only add a model, response schema,
		// permission boundary or approval policy: zero-valued strings mean
		// "not customized" in this serializable struct, so they must inherit
		// the default text rather than silently erase it. A caller that truly
		// needs blank instructions can still supply an explicit non-empty
		// replacement prompt.
		specs[i].Description = cmp.Or(specs[i].Description, gp.Description)
		specs[i].SystemPrompt = cmp.Or(specs[i].SystemPrompt, gp.SystemPrompt)
	} else if !cfg.noGeneral && !prof.NoGeneralPurpose {
		gp.hosted = cfg.lean && cfg.runner != nil // the host derives it from the definition
		specs = append(specs, gp)
	}
	build := func(s SubAgent) (*agent.Agent, error) {
		if s.Agent != nil {
			if len(cfg.subMW) == 0 {
				return s.Agent, nil
			}
			return s.Agent.WithMiddleware(inheritedSubAgentMiddleware(s.Agent.Middleware(), cfg.subMW)...)
		}
		sm, tools := s.Model, s.Tools
		if sm == nil {
			sm = m
		}
		if tools == nil {
			tools = cfg.tools
		}
		if s.ReadOnly {
			// Filter after inheritance so ReadOnly has the same meaning for the
			// default main-agent tools and for an explicit specialist tool list.
			tools = filterReadOnlyTools(tools)
		}
		fc := cfg.filesystemConfig()
		if s.Permissions != nil {
			fc.Permissions = s.Permissions
		}
		if s.ReadOnly {
			if fc.OffloadBinary && fc.BlobRoot != "" && cleanPath(fc.BlobRoot) == "/" {
				return nil, errors.New("deep: read-only binary offload blob root cannot be /")
			}
			fc.Tools = restrictReadOnlyFileTools(fc.Tools)
			// Prepend the write denial so it wins over inherited or custom
			// permission rules; first match decides in filesystem permissions.
			fc.Permissions = append([]Permission{Deny(Write, "/**")}, fc.Permissions...)
			// Framework bookkeeping (large-result offload, history archives and
			// blobs) is part of the sub-agent's execution state, not workspace
			// content. Route those reserved prefixes to thread state before the
			// filesystem or summarizer can write them through the workspace backend.
			fc.Backend = readOnlyBackend(fc.Backend, fc.BlobRoot, fc.OffloadBinary)
		}
		fsMW := Filesystem(fc)
		interrupt := cfg.interruptOn
		if s.InterruptOn != nil {
			interrupt = s.InterruptOn
		}
		var base []agent.Middleware
		if s.ReadOnly {
			// Put the read-only guard at the outside of the sub-agent onion. A
			// mutating call is refused before any approval middleware can pause
			// for a human answer that would still leave the sub-agent writable.
			base = append(base, readOnlyMiddleware{})
		}
		if len(interrupt) > 0 {
			base = append(base, HumanInTheLoop(interrupt))
		}
		summary := summaryFor(cfg.summary, sm)
		if summary.Archive == nil {
			// Use the same effective backend as this sub-agent's filesystem. For
			// ReadOnly that backend routes bookkeeping prefixes to thread state;
			// using the parent's raw workspace backend here would bypass that
			// boundary even though every file tool itself is read-only.
			summary.Archive = historyArchive(fc.Backend)
		}
		base = append(base, TodoList(), fsMW, Summarization(summary, sm))
		stack := append(base, s.Middleware...)
		stack = mergeByName(stack, cfg.subMW)
		// the sub-agent's own model selects its profile (Deep Agents
		// applies harness profiles to declarative sub-agents too)
		sprof := ps.For(sm)
		system := s.SystemPrompt
		if sprof.BaseSystemPrompt != "" && !(s.Name == GeneralPurpose && sprof.GeneralPurpose != nil && sprof.GeneralPurpose.SystemPrompt != "") {
			system = sprof.BaseSystemPrompt
		}
		stack = applyProfile(sprof, stack)
		return agent.New(agent.Config{Name: s.Name, SystemPrompt: system, Model: sm, Tools: tools,
			Middleware: stack, Store: cmp.Or(cfg.sessions, log.NewMemory()), KV: cfg.kv, Vault: cfg.vault, Workdir: cfg.workdir,
			Durability: cfg.durability, Multitask: cfg.multitask, RequestLog: cfg.requestLog})
	}
	for _, s := range specs {
		if len(s.ResponseSchema) > 0 && s.Name != "" {
			subs.schemas[s.Name] = append(json.RawMessage(nil), s.ResponseSchema...)
		}
		if s.ReadOnly && (s.Agent != nil || s.Run != nil) {
			out.Close()
			return cfg, nil, fmt.Errorf("deep: read-only sub-agent %q must be declarative; Agent and Run sub-agents own their execution stack", s.Name)
		}
		if s.hosted && s.Name != "" && !subs.hosted[s.Name] {
			subs.hosted[s.Name] = true
			subs.descs = append(subs.descs, strings.TrimSuffix(fmt.Sprintf("- %s: %s", s.Name, s.Description), ": "))
			continue
		}
		if s.Run != nil && s.Name != "" && subs.funcs[s.Name] == nil && subs.agents[s.Name] == nil {
			subs.funcs[s.Name] = s.Run
			subs.descs = append(subs.descs, fmt.Sprintf("- %s: %s", s.Name, s.Description))
			continue
		}
		if s.Name == "" || subs.agents[s.Name] != nil || subs.funcs[s.Name] != nil || subs.hosted[s.Name] {
			out.Close()
			return cfg, nil, fmt.Errorf("deep: sub-agent %q is unnamed or defined twice", s.Name)
		}
		sa, err := build(s)
		if err != nil {
			out.Close()
			return cfg, nil, fmt.Errorf("deep: sub-agent %s: %w", s.Name, err)
		}
		subs.agents[s.Name] = sa
		subs.descs = append(subs.descs, fmt.Sprintf("- %s: %s", s.Name, s.Description))
	}
	async := newAsyncSubAgents(cfg.wake, cfg.wakePoll, cfg.maxRunning)
	for _, r := range cfg.remote {
		if r.Name == "" || r.Agent == nil || async.agents[r.Name] != nil {
			out.Close()
			return cfg, nil, fmt.Errorf("deep: remote sub-agent %q is unnamed, has no agent or is defined twice", r.Name)
		}
		async.agents[r.Name] = r.Agent
		async.descs = append(async.descs, fmt.Sprintf("- %s (remote): %s", r.Name, r.Description))
	}
	for _, s := range cfg.async {
		if len(s.ResponseSchema) > 0 {
			out.Close()
			return cfg, nil, fmt.Errorf("deep: async sub-agent %q cannot declare a synchronous task response schema", s.Name)
		}
		if s.ReadOnly && (s.Agent != nil || s.Run != nil) {
			out.Close()
			return cfg, nil, fmt.Errorf("deep: read-only async sub-agent %q must be declarative; Agent and Run sub-agents own their execution stack", s.Name)
		}
		if s.Name == "" || async.agents[s.Name] != nil {
			out.Close()
			return cfg, nil, fmt.Errorf("deep: async sub-agent %q is unnamed or defined twice", s.Name)
		}
		sa, err := build(s)
		if err != nil {
			out.Close()
			return cfg, nil, fmt.Errorf("deep: async sub-agent %s: %w", s.Name, err)
		}
		async.addLocal(s.Name, sa)
		async.descs = append(async.descs, fmt.Sprintf("- %s: %s", s.Name, s.Description))
	}

	// context management: the host's, else deep's (Deep Agents'
	// compression, done earlier and losslessly first): old write/edit
	// contents become pointers to the files, then old messages fold into a
	// summary whose sources stay readable under /conversation_history/;
	// the agent may also compact on its own between tasks
	var ctxMW []agent.Middleware
	var pipeline agent.Middleware
	switch {
	case cfg.compaction != nil:
		ctxMW = []agent.Middleware{cfg.compaction}
		pipeline = contextPipelineMW(&cfg, m, SummarizationConfig{}, false)
	case !cfg.noSummary:
		sc := summaryFor(cfg.summary, m)
		if sc.Archive == nil {
			sc.Archive = historyArchive(cfg.fsBackend())
		}
		ctxMW = []agent.Middleware{CompactTool()}
		pipeline = contextPipelineMW(&cfg, m, sc, true)
	default:
		pipeline = contextPipelineMW(&cfg, m, SummarizationConfig{}, false)
	}
	if cfg.lean {
		// only the capabilities the definition asked for, plus context
		// management: the host provides the rest of the agent
		out.Middleware = append(out.Middleware, ctxMW...)
		if len(subs.agents)+len(subs.funcs)+len(subs.hosted) > 0 {
			out.Middleware = append(out.Middleware, subs)
		}
		if len(async.agents) > 0 {
			out.Middleware = append(out.Middleware, async)
		}
		if sk := cfg.skillsMW(); sk != nil {
			out.Middleware = append(out.Middleware, sk)
		}
		if len(cfg.memTools) > 0 {
			out.Middleware = append(out.Middleware, memoryTools(cfg.memTools))
		}
		// A lean host-provided compaction owns the whole context-management
		// seam; otherwise use deep's explicit pipeline here too.
		if pipeline != nil && cfg.compaction == nil {
			out.Middleware = append(out.Middleware, pipeline)
		}
		out.Middleware = mergeByName(out.Middleware, cfg.middleware)
		return cfg, out, nil
	}
	// Deep Agents' stack order: filesystem, sub-agents, compact tool,
	// the caller's middleware (same name = replaced in place), skills,
	// memory, unsupported-content filtering, the explicit context pipeline,
	// and refusal handling.
	var core []agent.Middleware
	if len(cfg.interruptOn) > 0 {
		core = append(core, HumanInTheLoop(cfg.interruptOn))
	}
	core = append(core, TodoList(), cfg.filesystem())
	if len(subs.agents)+len(subs.funcs)+len(subs.hosted) > 0 {
		core = append(core, subs)
	}
	core = append(core, ctxMW...)
	if len(async.agents) > 0 {
		core = append(core, async)
	}
	if in := cfg.interpreterMW(subs); in != nil {
		core = append(core, in)
	}
	stack := applyProfile(prof, mergeByName(core, cfg.middleware))
	stack = slices.DeleteFunc(stack, func(mw agent.Middleware) bool {
		return mw.Name() != NameFilesystem && slices.Contains(cfg.without, mw.Name())
	})
	var tail []agent.Middleware
	if sk := cfg.skillsMW(); sk != nil {
		tail = append(tail, sk)
	}
	if len(cfg.memTools) > 0 {
		tail = append(tail, memoryTools(cfg.memTools))
	}
	if len(cfg.memory) > 0 {
		tail = append(tail, Memory(cfg.fsBackend(), cfg.memory...))
	}
	tail = append(tail, unsupportedContent{m})
	if pipeline != nil {
		tail = append(tail, pipeline)
	}
	tail = append(tail, modelRefusal(true))
	stack = mergeByName(stack, tail)
	// The pipeline is a tail built-in for security/ordering reasons, but it is
	// also the documented replacement point for context management. Let an
	// explicit user middleware of that name win after the tail is assembled.
	for _, mw := range append(slices.Clone(cfg.middleware), prof.Middleware...) {
		if mw != nil && mw.Name() == "context_pipeline" {
			stack = mergeByName(stack, []agent.Middleware{mw})
		}
	}

	out.Middleware = stack
	return cfg, out, nil
}

// skillsMW is the skills middleware of the configured dirs and host
// catalog (nil: none).
func (c *config) skillsMW() agent.Middleware {
	if len(c.skills) == 0 && c.skillCat == nil && len(c.skillTools) == 0 && c.skillRes == nil {
		return nil
	}
	b := c.skillBackend
	if b == nil {
		b = c.fsBackend()
	}
	return SkillsWith(SkillsConfig{Backend: b, Dirs: c.skills, Tools: c.skillTools, Resolve: c.skillRes,
		Catalog: c.skillCat, GateOffered: c.skillGate})
}

// memoryTools offers a host's long-term memory tools.
type memoryTools []tool.Tool

func (memoryTools) Name() string         { return "memory_tools" }
func (t memoryTools) Tools() []tool.Tool { return t }

// fsBackend is the file backend of the agent's filesystem.
func (c *config) fsBackend() Backend {
	if c.fsCfg != nil && c.fsCfg.Backend != nil {
		return c.fsCfg.Backend
	}
	if c.backend != nil {
		return c.backend
	}
	return StateBackend()
}

// needsApproval reports whether WithInterruptOn covers tool name.
func (c *config) needsApproval(name string) bool {
	for pat := range c.interruptOn {
		if ok, _ := path.Match(pat, name); ok || pat == name {
			return true
		}
	}
	return false
}

// historyArchive keeps summarized messages as Markdown files under
// /conversation_history/ in the agent's file backend.
func historyArchive(b Backend) func(context.Context, string, []schema.Message) (string, []log.Entry, error) {
	return func(ctx context.Context, name string, msgs []schema.Message) (string, []log.Entry, error) {
		p := "/conversation_history/" + label(name) + ".md"
		text := transcript(msgs)
		if inState(b, p) { // no tool call to write through: commit with the reply
			e, err := fileUpdateEntry(map[string]*FileData{p: {Content: text, Modified: time.Now().UTC()}})
			return p, []log.Entry{e}, err
		}
		return p, nil, b.Write(ctx, p, []byte(text))
	}
}

// inState reports whether p is kept in the thread state. Backend wrappers
// that preserve routing semantics (notably the read-only sub-agent backend)
// implement routesToState because backend.Route can only inspect the concrete
// composite type, not optional capabilities forwarded by another package.
func inState(b Backend, p string) bool {
	if routed, ok := b.(interface{ routesToState(string) bool }); ok {
		return routed.routesToState(p)
	}
	_, ok := backend.Route(b, p).(stateBackend)
	return ok
}

// summaryFor fills the summarizer model (the agent's own by default).
func summaryFor(c SummarizationConfig, m model.Model) SummarizationConfig {
	if c.Model == nil {
		c.Model = m
	}
	return c
}

// mergeByName appends extra to base; an entry named like one already in
// base replaces it in place.
func mergeByName(base, extra []agent.Middleware) []agent.Middleware {
	out := slices.Clone(base)
	for _, mw := range extra {
		if i := slices.IndexFunc(out, func(b agent.Middleware) bool { return b.Name() == mw.Name() }); i >= 0 {
			out[i] = mw
			continue
		}
		out = append(out, mw)
	}
	return out
}
