// Package deep builds a full-featured agent in one call (Deep Agents'
// create_deep_agent): planning, a file system, sub-agents, history
// summarization, skills, memory and human approval, on the durable
// kernel (in-memory checkpoints by default; pass WithCheckpointer or
// WithStore for SQLite, PostgreSQL or MySQL).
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
// Threads keep checkpoints in memory by default (no database driver is
// linked into the main module). Pass WithCheckpointer (e.g.
// kernel/checkpoint/sqlite.Open) or WithStore (SQLite, PostgreSQL or MySQL
// via integrations/store/*) for durable threads, or register a default
// file-backed store with RegisterDefaultStore for WithStateDir.
//
// # Applications and hosts
//
// Applications need New / Open, the With… options, SubAgent, the file
// backends and the event and approval helpers. Hosts that assemble
// agent.Definition values inside their own engine (such as
// github.com/threads3/runtime) use package deep/host.
package deep

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/backend"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/kernel/checkpoint/storesaver"
	"github.com/threads3/threads3/kernel/kvstore"
	"github.com/threads3/threads3/mcp"
	"github.com/threads3/threads3/mcp/mcptool"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/session"
	"github.com/threads3/threads3/skills"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

// Agent is a deep agent; it embeds the agentkit.Agent API (Invoke,
// Stream, Run, State, Graph). Close it to release the checkpoint store.
// Like agentkit.Agent it is safe for concurrent use: share one agent
// across requests, one thread per conversation.
type Agent struct {
	*agentkit.Agent
	closer io.Closer
}

// Close releases resources owned by the agent (a registered default
// file store or MCP connections; no-op otherwise).
func (a *Agent) Close() error {
	if a.closer != nil {
		return a.closer.Close()
	}
	return nil
}

// Option configures New.
type Option func(*config) error

type config struct {
	modelLog    agentkit.ModelLog    // also given to sub-agents
	sessionLog  *agentkit.SessionLog // also given to sub-agents
	profiles    *Profiles            // nil = the process-wide registry
	name        string
	system      string
	tools       []tool.Tool
	middleware  []agentkit.Middleware
	subMW       []agentkit.Middleware // withSubAgentMiddleware
	subagents   []SubAgent
	async       []AsyncSubAgent
	remote      []RemoteSubAgent
	mcp         []mcp.ServerConfig
	wake        func(ctx context.Context, taskID string)
	wakePoll    time.Duration
	maxRunning  int
	kv          kvstore.Store
	interp      Interpreter
	noGeneral   bool
	skills      []string
	blobRoot    string // WithBinaryOffload
	skillTools  []tool.Tool
	skillRes    func(string, *agentkit.Runtime) []tool.Tool
	skillCat    func(context.Context) *skills.Catalog // Host.Skills
	memTools    []tool.Tool                           // Host.Memory
	memory      []string
	backend     Backend
	permissions []Permission
	fileTools   []string
	fsCfg       *FilesystemConfig
	interruptOn map[string]agentkit.InterruptConfig
	saver       checkpoint.Saver
	sessions    session.Store
	stateDir    string
	stateDirSet bool
	inMemory    bool
	summary     SummarizationConfig
	noSummary   bool
	compaction  agentkit.Middleware // Host.Compaction: replaces deep's context management
	without     []string
	runner      SubAgentRunner
	lean        bool // withLean
	dialect     string
	extra       []agentkit.Option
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
func WithMiddleware(ms ...agentkit.Middleware) Option {
	return func(c *config) error { c.middleware = append(c.middleware, ms...); return nil }
}

// WithSubAgents adds specialists for the `task` tool.
func WithSubAgents(ss ...SubAgent) Option {
	return func(c *config) error { c.subagents = append(c.subagents, ss...); return nil }
}

// WithAsyncSubAgents adds background specialists the agent starts with
// start_async_task and follows with check / update / cancel / list
// (Deep Agents' async subagents). Tasks run in this process on threads of
// the agent's checkpointer; finished ones are reported at the start of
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

// WithSkillTools adds skill tools: a tool a skill lists in include_tools
// is offered only after the agent read that skill (SkillsConfig.Tools).
func WithSkillTools(ts ...tool.Tool) Option {
	return func(c *config) error { c.skillTools = append(c.skillTools, ts...); return nil }
}

// WithSkillToolResolver maps the include_tools names of read skills to
// tools at run time (SkillsConfig.Resolve).
func WithSkillToolResolver(fn func(name string, rt *agentkit.Runtime) []tool.Tool) Option {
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

func (c *config) filesystem() agentkit.Middleware {
	if c.fsCfg != nil {
		fc := *c.fsCfg
		if fc.Dialect == "" {
			fc.Dialect = c.dialect
		}
		return Filesystem(fc)
	}
	return Filesystem(FilesystemConfig{Backend: c.backend, Tools: c.fileTools, Permissions: c.permissions, Dialect: c.dialect,
		OffloadBinary: c.blobRoot != "", BlobRoot: c.blobRoot})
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
			c.interruptOn = map[string]agentkit.InterruptConfig{}
		}
		for _, t := range tools {
			c.interruptOn[t] = agentkit.InterruptConfig{}
		}
		return nil
	}
}

// WithInterruptConfig pauses tools with per-tool settings.
func WithInterruptConfig(rules map[string]agentkit.InterruptConfig) Option {
	return func(c *config) error {
		if c.interruptOn == nil {
			c.interruptOn = map[string]agentkit.InterruptConfig{}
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

// WithCheckpointer stores threads in s instead of the default in-memory
// checkpointer.
//
// Deprecated: checkpoint persistence of agent threads converges on the
// session log — use WithSessionStore with one of the session stores
// (session.NewMemory / NewJSONL / NewSQL). Migration guide:
// docs/migration.md. This option is removed in a coming release.
func WithCheckpointer(s checkpoint.Saver) Option {
	return func(c *config) error { c.saver = s; return nil }
}

// WithStore keeps threads in a framework store (SQLite, PostgreSQL or
// MySQL — e.g. postgres.Open) under scope, next to the runtime's tables.
// A thread runs in one process at a time across every process sharing the
// store (a lease per thread; see WithMultitask).
//
// Deprecated: migrate to WithSessionStore — the same store bridges into
// database/sql with Store.SQLDB, and session.NewSQL keeps the same
// leases on the same database. Migration guide: docs/migration.md.
// This option is removed in a coming release.
func WithStore(st store.Store, scope string) Option {
	return func(c *config) error { c.saver = storesaver.New(st, scope); return nil }
}

// WithSessionStore runs the agent's threads — and its sub-agents' — on a
// session log instead of kernel checkpoints (agentkit.WithSessionStore):
// one session per thread holds the conversation as Message entries and
// the scheduler's records, so a thread resumes from the log alone and
// session.Load shows it as the model sees it. Exclusive with
// WithCheckpointer / WithStore / InMemory / WithStateDir.
func WithSessionStore(st session.Store) Option {
	return func(c *config) error { c.sessions = st; return nil }
}

// WithKVStore gives the agent and its sub-agents a long-term store shared
// across threads (LangChain's store=): agentkit Runtime.Store, used by
// StoreBackend and memory.
func WithKVStore(kv kvstore.Store) Option { return func(c *config) error { c.kv = kv; return nil } }

// WithMultitask sets what an Invoke on a thread that is already running
// does: wait for it (kernel.MultitaskEnqueue, default) or fail with
// kernel.ErrThreadBusy (kernel.MultitaskReject) — LangGraph's deployment
// "double texting" strategies, in the library.
func WithMultitask(s kernel.MultitaskStrategy) Option {
	return func(c *config) error { c.extra = append(c.extra, agentkit.WithMultitask(s)); return nil }
}

// WithModelLog records every model call of the agent and of its
// sub-agents (their threads are below the parent's, so a log's
// ModelCalls(thread) lists them with the parent's)
// (request as sent, reply, raw provider exchanges) — for debugging, e.g.
// the kernel inspector's Model I/O tab (agentkit.WithModelLog).
func WithModelLog(l agentkit.ModelLog) Option {
	return func(c *config) error { c.modelLog = l; c.extra = append(c.extra, agentkit.WithModelLog(l)); return nil }
}

// WithSessionLog records what the model sees — prompt, tools, model and
// messages of every request, and every reply — into l's session store,
// for the agent and its sub-agents (one session per thread; sub-agent
// threads are below the parent's, so their session ids are hashed:
// agentkit.SessionLog.SessionID). The caller closes l.
func WithSessionLog(l *agentkit.SessionLog) Option {
	return func(c *config) error {
		c.sessionLog = l
		c.extra = append(c.extra, agentkit.WithSessionLog(l))
		return nil
	}
}

// WithDurability sets when the agent's steps reach the checkpointer
// (agentkit.WithDurability).
func WithDurability(d kernel.Durability) Option {
	return func(c *config) error { c.extra = append(c.extra, agentkit.WithDurability(d)); return nil }
}

// WithStateDir puts the default file store at dir/deep.db (requires
// RegisterDefaultStore, e.g. with kernel/checkpoint/sqlite.Open).
//
// Deprecated: use WithSessionStore(session.NewJSONL(dir)) — zero-dependency
// file persistence without a store registration. Migration guide:
// docs/migration.md. This option is removed in a coming release.
func WithStateDir(dir string) Option {
	return func(c *config) error { c.stateDir = dir; c.stateDirSet = true; return nil }
}

// InMemory keeps threads in process memory (tests, throwaway runs).
func InMemory() Option { return func(c *config) error { c.inMemory = true; return nil } }

// WithSummarization tunes history summarization.
func WithSummarization(s SummarizationConfig) Option {
	return func(c *config) error { c.summary = s; return nil }
}

// WithoutSummarization drops the main agent's context management (a host
// managing the context itself; deep/host.Host.Compaction installs the host's
// in its place); sub-agents keep theirs.
func WithoutSummarization() Option { return func(c *config) error { c.noSummary = true; return nil } }

// WithAgentOptions passes agentkit options through (WithOutput[T],
// WithWorkdir, WithSandbox, WithMaxSteps, WithChannels, ...).
func WithAgentOptions(opts ...agentkit.Option) Option {
	return func(c *config) error { c.extra = append(c.extra, opts...); return nil }
}

// WithOutput asks for a structured answer of type T (read it with
// agentkit.Output[T]).
func WithOutput[T any]() Option { return WithAgentOptions(agentkit.WithOutput[T]()) }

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
// use it to serve deep agents; New builds an agentkit agent on it.
type Harness struct {
	Middleware []agentkit.Middleware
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

// DefaultHistoryLimit is how many checkpoints a deep agent keeps per
// thread (older ones are pruned after each invocation; the conversation
// itself is in the latest checkpoint). Override with
// WithAgentOptions(agentkit.WithHistoryLimit(n)), 0 = keep all.
const DefaultHistoryLimit = 256

// New builds a deep agent around m.
func New(m model.Model, opts ...Option) (*Agent, error) {
	cfg, h, saver, err := buildHarness(m, opts...)
	if err != nil {
		return nil, err
	}
	out := &Agent{closer: h.closer}
	aopts := append([]agentkit.Option{agentkit.WithName(cfg.name), agentkit.WithSystemPrompt(cfg.system), agentkit.WithTools(cfg.tools...),
		agentkit.WithMiddleware(h.Middleware...), agentkit.WithStore(cfg.kv),
		agentkit.WithHistoryLimit(DefaultHistoryLimit)}, threadsOption(cfg, saver)...)
	aopts = append(aopts, cfg.extra...)
	a, err := agentkit.New(m, aopts...)
	if err != nil {
		out.Close()
		return nil, err
	}
	out.Agent = a
	return out, nil
}

// NewHarness builds the harness of a deep agent around m (see Harness).
// Sub-agents run on the configured thread store (WithCheckpointer /
// WithStore / InMemory, default in-memory); Close releases owned
// resources.
func NewHarness(m model.Model, opts ...Option) (*Harness, error) {
	_, h, _, err := buildHarness(m, opts...)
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

// threadsOption is the agentkit thread storage of the agent and its
// sub-agents: the session log when configured, else the checkpointer.
func threadsOption(cfg config, saver checkpoint.Saver) []agentkit.Option {
	if cfg.sessions != nil {
		return []agentkit.Option{agentkit.WithSessionStore(cfg.sessions)}
	}
	//lint:ignore SA1019 deep.WithCheckpointer forwards to its agentkit counterpart — both deprecated together.
	return []agentkit.Option{agentkit.WithCheckpointer(saver)}
}

func buildHarness(m model.Model, opts ...Option) (config, *Harness, checkpoint.Saver, error) {
	if m == nil {
		return config{}, nil, nil, errors.New("deep: nil model")
	}
	cfg := config{name: "deep-agent", backend: StateBackend(), stateDir: ".threads3"}
	for _, o := range opts {
		if err := o(&cfg); err != nil {
			return cfg, nil, nil, err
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
			return cfg, nil, nil, fmt.Errorf("deep: MCP server %s: %w", sc.Name, err)
		}
		closers = append(closers, func() error { srv.Close(); return nil })
		cfg.tools = append(cfg.tools, mcptool.FromServer(srv)...)
	}
	out.Tools = slices.Clone(cfg.tools)
	if cfg.sessions == nil && cfg.saver == nil && !cfg.inMemory && !cfg.stateDirSet && defaultStoreOpener() == nil &&
		os.Getenv("THREADS3_AGENTKIT_SESSION") == "1" {
		// test switch: run deep agents on the session loop (the deep
		// suite runs in both modes)
		cfg.sessions = session.NewMemory()
	}
	var saver checkpoint.Saver
	if cfg.sessions != nil {
		switch {
		case cfg.saver != nil:
			return cfg, nil, nil, errors.New("deep: WithSessionStore and WithCheckpointer/WithStore are exclusive")
		case cfg.inMemory:
			return cfg, nil, nil, errors.New("deep: WithSessionStore and InMemory are exclusive")
		case cfg.stateDirSet:
			return cfg, nil, nil, errors.New("deep: WithSessionStore and WithStateDir are exclusive")
		}
	} else {
		saver = cfg.saver
		switch {
		case saver != nil:
		case cfg.inMemory:
			saver = checkpoint.NewMemory()
		case cfg.stateDirSet || defaultStoreOpener() != nil:
			st, closeStore, err := openDefaultStore(filepath.Join(cfg.stateDir, "deep.db"))
			if err != nil {
				return cfg, nil, nil, fmt.Errorf("deep: open thread store: %w", err)
			}
			saver = st
			closers = append(closers, closeStore)
		default:
			saver = checkpoint.NewMemory()
		}
	}

	subs := &subAgents{runner: cfg.runner, hosted: map[string]bool{}, agents: map[string]*agentkit.Agent{}, funcs: map[string]func(context.Context, string, string) (string, error){}}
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
	if !cfg.noGeneral && !prof.NoGeneralPurpose && !slices.ContainsFunc(specs, func(s SubAgent) bool { return s.Name == GeneralPurpose }) {
		gp := SubAgent{Name: GeneralPurpose,
			Description:  "General-purpose agent with the same tools as you, for research and multi-step work that would clutter your context.",
			SystemPrompt: GeneralPrompt}
		if g := prof.GeneralPurpose; g != nil {
			gp.Description, gp.SystemPrompt = cmp.Or(g.Description, gp.Description), cmp.Or(g.SystemPrompt, gp.SystemPrompt)
		}
		gp.hosted = cfg.lean && cfg.runner != nil // the host derives it from the definition
		specs = append(specs, gp)
	}
	build := func(s SubAgent) (*agentkit.Agent, error) {
		if s.Agent != nil {
			return s.Agent, nil
		}
		sm, tools := s.Model, s.Tools
		if sm == nil {
			sm = m
		}
		if tools == nil {
			tools = cfg.tools
		}
		fsMW := cfg.filesystem()
		if s.Permissions != nil {
			fc := FilesystemConfig{Backend: cfg.backend, Tools: cfg.fileTools, Dialect: cfg.dialect}
			if cfg.fsCfg != nil {
				fc = *cfg.fsCfg
			}
			fc.Permissions = s.Permissions
			fsMW = Filesystem(fc)
		}
		stack := append([]agentkit.Middleware{TodoList(), fsMW, prebuilt.Summarization(summaryFor(cfg.summary, sm))}, s.Middleware...)
		stack = mergeByName(stack, cfg.subMW)
		interrupt := cfg.interruptOn
		if s.InterruptOn != nil {
			interrupt = s.InterruptOn
		}
		if len(interrupt) > 0 {
			stack = append(stack, agentkit.HumanInTheLoop(interrupt))
		}
		// the sub-agent's own model selects its profile (Deep Agents
		// applies harness profiles to declarative sub-agents too)
		sprof := ps.For(sm)
		system := s.SystemPrompt
		if sprof.BaseSystemPrompt != "" && !(s.Name == GeneralPurpose && sprof.GeneralPurpose != nil && sprof.GeneralPurpose.SystemPrompt != "") {
			system = sprof.BaseSystemPrompt
		}
		stack = applyProfile(sprof, stack)
		sopts := append([]agentkit.Option{agentkit.WithName(s.Name), agentkit.WithSystemPrompt(system), agentkit.WithTools(tools...),
			agentkit.WithMiddleware(stack...), agentkit.WithStore(cfg.kv), agentkit.WithHistoryLimit(DefaultHistoryLimit)}, threadsOption(cfg, saver)...)
		if cfg.modelLog != nil {
			sopts = append(sopts, agentkit.WithModelLog(cfg.modelLog))
		}
		if cfg.sessionLog != nil {
			sopts = append(sopts, agentkit.WithSessionLog(cfg.sessionLog))
		}
		return agentkit.New(sm, sopts...)
	}
	for _, s := range specs {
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
			return cfg, nil, nil, fmt.Errorf("deep: sub-agent %q is unnamed or defined twice", s.Name)
		}
		sa, err := build(s)
		if err != nil {
			out.Close()
			return cfg, nil, nil, fmt.Errorf("deep: sub-agent %s: %w", s.Name, err)
		}
		subs.agents[s.Name] = sa
		subs.descs = append(subs.descs, fmt.Sprintf("- %s: %s", s.Name, s.Description))
	}
	async := newAsyncSubAgents(cfg.wake, cfg.wakePoll, cfg.maxRunning)
	for _, r := range cfg.remote {
		if r.Name == "" || r.Agent == nil || async.agents[r.Name] != nil {
			out.Close()
			return cfg, nil, nil, fmt.Errorf("deep: remote sub-agent %q is unnamed, has no agent or is defined twice", r.Name)
		}
		async.agents[r.Name] = r.Agent
		async.descs = append(async.descs, fmt.Sprintf("- %s (remote): %s", r.Name, r.Description))
	}
	for _, s := range cfg.async {
		if s.Name == "" || async.agents[s.Name] != nil {
			out.Close()
			return cfg, nil, nil, fmt.Errorf("deep: async sub-agent %q is unnamed or defined twice", s.Name)
		}
		sa, err := build(s)
		if err != nil {
			out.Close()
			return cfg, nil, nil, fmt.Errorf("deep: async sub-agent %s: %w", s.Name, err)
		}
		async.addLocal(s.Name, sa)
		async.descs = append(async.descs, fmt.Sprintf("- %s: %s", s.Name, s.Description))
	}

	// context management: the host's, else deep's (Deep Agents'
	// compression, done earlier and losslessly first): old write/edit
	// contents become pointers to the files, then old messages fold into a
	// summary whose sources stay readable under /conversation_history/;
	// the agent may also compact on its own between tasks
	var ctxMW []agentkit.Middleware
	switch {
	case cfg.compaction != nil:
		ctxMW = []agentkit.Middleware{cfg.compaction}
	case !cfg.noSummary:
		sc := summaryFor(cfg.summary, m)
		if sc.Archive == nil {
			sc.Archive = historyArchive(cfg.fsBackend())
		}
		ctxMW = []agentkit.Middleware{prebuilt.TruncateArgs(prebuilt.TruncateArgsConfig{TriggerFraction: 0.5, MaxChars: 2000,
			Tools: []string{ToolWriteFile, ToolEditFile}, Suffix: "…(truncated: the file has the full content)"}),
			prebuilt.Summarization(sc), prebuilt.CompactTool()}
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
		out.Middleware = mergeByName(out.Middleware, cfg.middleware)
		return cfg, out, saver, nil
	}
	// Deep Agents' stack order: filesystem, sub-agents, summarization,
	// (dangling tool calls are closed by agentkit), the caller's
	// middleware (same name = replaced in place), skills, prompt caching,
	// memory, human-in-the-loop, refusals.
	core := []agentkit.Middleware{TodoList(), cfg.filesystem()}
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
	stack = slices.DeleteFunc(stack, func(mw agentkit.Middleware) bool {
		return mw.Name() != NameFilesystem && slices.Contains(cfg.without, mw.Name())
	})
	var tail []agentkit.Middleware
	if sk := cfg.skillsMW(); sk != nil {
		tail = append(tail, sk)
	}
	if len(cfg.memTools) > 0 {
		tail = append(tail, memoryTools(cfg.memTools))
	}
	tail = append(tail, prebuilt.PromptCaching("5m"))
	if len(cfg.memory) > 0 {
		tail = append(tail, Memory(cfg.fsBackend(), cfg.memory...))
	}
	if len(cfg.interruptOn) > 0 {
		tail = append(tail, agentkit.HumanInTheLoop(cfg.interruptOn))
	}
	tail = append(tail, prebuilt.UnsupportedContent(), prebuilt.ModelRefusal(true))
	stack = mergeByName(stack, tail)

	out.Middleware = stack
	return cfg, out, saver, nil
}

// skillsMW is the skills middleware of the configured dirs and host
// catalog (nil: none).
func (c *config) skillsMW() agentkit.Middleware {
	if len(c.skills) == 0 && c.skillCat == nil {
		return nil
	}
	return SkillsWith(SkillsConfig{Backend: c.fsBackend(), Dirs: c.skills, Tools: c.skillTools, Resolve: c.skillRes,
		Catalog: c.skillCat, GateOffered: c.skillCat != nil})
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
func historyArchive(b Backend) func(context.Context, *agentkit.ModelRequest, string, []schema.Message) (string, []kernel.Write, error) {
	return func(ctx context.Context, _ *agentkit.ModelRequest, name string, msgs []schema.Message) (string, []kernel.Write, error) {
		p := "/conversation_history/" + label(name) + ".md"
		text := prebuilt.Transcript(msgs)
		if inState(b, p) { // no tool call to write through: commit with the reply
			return p, []kernel.Write{Files.Set(map[string]*FileData{p: {Content: text, Modified: time.Now().UTC()}})}, nil
		}
		return p, nil, b.Write(ctx, p, []byte(text))
	}
}

// inState reports whether p is kept in the thread state.
func inState(b Backend, p string) bool {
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
func mergeByName(base, extra []agentkit.Middleware) []agentkit.Middleware {
	out := slices.Clone(base)
	for _, mw := range extra {
		if i := slices.IndexFunc(out, func(b agentkit.Middleware) bool { return b.Name() == mw.Name() }); i >= 0 {
			out[i] = mw
			continue
		}
		out = append(out, mw)
	}
	return out
}
