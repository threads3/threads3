// Package local is the desktop entrypoint: it opens the flock on the
// state dir, the SQLite store and the runtime engine, wiring the
// default coding tool set — one call gives a fully working client.
package local

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/blob"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/instructions"
	"github.com/threads3/framework/integrations/otel"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/internal/configdir"
	"github.com/threads3/framework/internal/flock"
	"github.com/threads3/framework/kernel/checkpoint"
	"github.com/threads3/framework/kernel/checkpoint/storesaver"
	"github.com/threads3/framework/mcp"
	"github.com/threads3/framework/mcp/mcptool"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/skills"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
	webtools "github.com/threads3/framework/tools/web"
)

// Config configures Open.
type Config struct {
	// Engine carries the engine options local.Open passes through unchanged
	// (sub-agents, graphs, middleware, hooks, sandbox defaults, multi-instance
	// guard, …); local.Open sets Store, Models, Tools, Workdir, StateDir,
	// Blobs, Skills, Memory, Instructions and Logger itself.
	Engine runtime.Config
	// Workspace is the directory tools operate in (required).
	Workspace string
	// StateDir holds state.db and the LOCK file; defaults to
	// <Workspace>/.threads3.
	StateDir string
	// Model is registered under name "default" and used when no
	// Definition.Model is set.
	Model model.Model
	// Models registers additional named models.
	Models map[string]model.Model
	// Tools registers extra tools alongside the built-in set.
	Tools []tool.Tool
	// Coding registers the built-in coding tools (read_file, bash, ...).
	Coding bool
	// Logger receives diagnostics; nil discards.
	Logger *slog.Logger
	// Store overrides the default SQLite store (e.g. Postgres for
	// `threads3 serve --store postgres`). When set, the state-dir flock
	// is skipped and Guard should carry the coordinator lock.
	Store store.Store
	// ReleaseGuard is invoked by Close (e.g. dropping an advisory lock).
	ReleaseGuard func()
	// FileMounts route absolute path prefixes of the coding file tools to
	// non-workspace backends (deep.CodingTools); only with Coding.
	FileMounts []coding.Mount
	// MemoryEmbed, when set, makes memory search semantic (keyword +
	// embedding similarity, memory.Semantic).
	MemoryEmbed memory.EmbedFunc
	// NoInstructions disables project-instruction (AGENTS.md) loading.
	NoInstructions bool
	// InstructionOptions choose the instruction file names and caps
	// (default AGENTS.md, instructions.FileLimit / TotalLimit).
	InstructionOptions instructions.Options
	// Skills overrides the skill catalog; nil loads
	// <workspace>/.threads3/skills and ~/.config/threads3/skills.
	Skills *skills.Catalog
	// Blobs replaces the default blob store (<stateDir>/blobs) — e.g. one
	// shared by several instances.
	Blobs blob.Store
	// Memory overrides the long-term memory store; nil builds the
	// default Router (project entries in the runtime store, user
	// entries in <configDir>/memories.json).
	Memory memory.Store
	// OrgMemory backs organization rules (memory.KindOrg) of the default
	// memory; nil uses <configDir>/org-memories.json.
	OrgMemory memory.Store
	// NoMCP disables MCP server loading; default loads
	// <configDir>/mcp.json plus a trusted <workspace>/.threads3/mcp.json.
	NoMCP bool
	// MCPOptions tune MCP connections (HTTP client — e.g. an SSRF-guarded
	// one —, stdio environment, probe timeout); Log and LogDir default to
	// the logger and <stateDir>/mcp.
	MCPOptions mcp.Options
	// NoHooks disables tool-hook loading (<configDir>/hooks.json plus a
	// trusted <workspace>/.threads3/hooks.json). An Engine.Hooks runner
	// set by the caller also replaces the loaded one.
	NoHooks bool
	// NoSkills disables the default skill catalog (and its directory
	// watcher) when Skills is nil.
	NoSkills bool
	// NoMemory disables the default long-term memory when Memory is nil
	// (no memory tools, no <memories> injection).
	NoMemory bool
	// Shell tunes the Coding bash tool (default / max timeout).
	Shell coding.ShellConfig
	// NoWebTools keeps web_fetch / web_search out of the Coding tool set.
	NoWebTools bool
	// Web overrides the web tools' configuration (search backend, SSRF
	// guard, allow-list dir); nil derives it from Getenv and ConfigDir.
	Web *webtools.Config
	// Getenv reads the environment-derived defaults (web search backend,
	// THREADS3_WEB_ALLOW_PRIVATE, OTEL_*); nil uses os.Getenv. Return ""
	// for everything to make Open ignore the process environment.
	Getenv func(string) string
	// RemoteSubAgents are remote async sub-agents deep definitions may
	// name (deep.EngineSpec.Remote).
	RemoteSubAgents map[string]deep.RemoteSubAgent
	// DeepAgents are code-built deep agents served by name: a definition
	// from deep.EngineDefinition runs one (HTTP, A2A, AG-UI, ACP, triggers).
	DeepAgents map[string]deep.EngineAgent
	// ConfigDir overrides the user config dir (global AGENTS.md, skills,
	// memories, MCP) for this instance only; "" uses internal/configdir.
	ConfigDir string
}

// Client is a running local threads3 instance: flock + store + engine.
type Client struct {
	otel *otel.Exporter
	*runtime.Engine
	st         store.Store
	lk         *flock.Lock
	release    func()
	mcpMu      sync.Mutex
	mcpServers []*mcp.Server
	hooksRes   *hooks.Result
	hookLines  []string
	mcpLines   []string
	mcpTools   []string
	mcpFailed  []MCPServerStatus
	skills     *skills.Catalog
	stopSkills func()
	deepHost   *deep.EngineHost
	ws, cfgDir string
	stateDir   string
	noInstr    bool
	mcpOpts    mcp.Options
	instrOpts  instructions.Options
}

// MCPServerStatus describes one configured MCP server for status displays.
type MCPServerStatus struct {
	Name   string   `json:"name"`
	Era    string   `json:"era,omitempty"`
	Status string   `json:"status"` // ok | unavailable | failed
	Tools  []string `json:"tools"`
	Error  string   `json:"error,omitempty"`
}

// Open starts a local instance: acquires the state-dir lock (a second
// Open on the same dir fails with state_conflict), opens SQLite at
// StateDir/state.db and starts the engine.
func Open(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Workspace == "" {
		return nil, schema.Errorf(schema.CodeInvalidInput, "local: Workspace required")
	}
	ws, err := filepath.Abs(cfg.Workspace)
	if err != nil {
		return nil, err
	}
	stateDir := cfg.StateDir
	if stateDir == "" {
		stateDir = filepath.Join(ws, ".threads3")
	}
	cfgDir := cfg.ConfigDir
	if cfgDir == "" {
		cfgDir = configdir.Dir()
	}
	getenv := cfg.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, err
	}
	// Keep runtime state out of git status: skills/ and mcp.json are
	// user-authored config and stay unignored.
	gi := filepath.Join(stateDir, ".gitignore")
	if _, err := os.Stat(gi); os.IsNotExist(err) {
		_ = os.WriteFile(gi, []byte("state.db*\nLOCK\nblobs/\nprocs/\nmcp/\nserver.token\nserver.addr\n"), 0o644)
	}
	var lk *flock.Lock
	st := cfg.Store
	if st == nil {
		// SQLite mode: the state-dir flock enforces a single local
		// writer. Postgres mode replaces it with the advisory guard
		// (multiple coordinators for one instance key are impossible).
		lk, err = flock.Acquire(stateDir)
		if err != nil {
			return nil, err
		}
		st, err = sqlite.Open(filepath.Join(stateDir, "state.db"))
		if err != nil {
			lk.Release()
			return nil, err
		}
	}
	release := func() {
		if cfg.ReleaseGuard != nil {
			cfg.ReleaseGuard()
		}
		if lk != nil {
			lk.Release()
		}
	}
	reg := tool.NewRegistry()
	var blobs blob.Store = blob.Open(filepath.Join(stateDir, "blobs"))
	if cfg.Blobs != nil {
		blobs = cfg.Blobs
	}
	var mounts []coding.Mount
	if cfg.Coding {
		// offloaded tool output is readable as /results/<sha>.txt
		mounts = append([]coding.Mount{runtime.ResultsMount(st, blobs)}, cfg.FileMounts...)
		for _, t := range append(deep.CodingFileTools(mounts...), coding.ShellToolsWith(cfg.Shell)...) {
			reg.Register(t)
		}
		if !cfg.NoWebTools {
			wcfg := webtools.Config{AllowPrivate: getenv("THREADS3_WEB_ALLOW_PRIVATE") == "1",
				ConfigDir: cfgDir, Search: webtools.BackendFromEnv(getenv)}
			if cfg.Web != nil {
				wcfg = *cfg.Web
			}
			for _, t := range webtools.Tools(wcfg) {
				reg.Register(t)
			}
		}
	}
	for _, t := range cfg.Tools {
		reg.Register(t)
	}
	// MCP servers start at Open so their tools exist in the registry
	// before the engine is created; expanded env/header secrets never
	// reach logs or events (Server log lines carry no config values).
	var mcpServers []*mcp.Server
	var mcpLines, mcpToolNames []string
	var mcpFailed []MCPServerStatus
	closeMCP := func() {
		for _, s := range mcpServers {
			s.Close()
		}
	}
	mcpOpts := cfg.MCPOptions
	if mcpOpts.LogDir == "" {
		mcpOpts.LogDir = filepath.Join(stateDir, "mcp")
	}
	if mcpOpts.Log == nil {
		mcpOpts.Log = func(f string, a ...any) {
			if cfg.Logger != nil {
				cfg.Logger.Info(fmt.Sprintf(f, a...))
			}
		}
	}
	if !cfg.NoMCP {
		res, err := mcp.Load(cfgDir, ws)
		if err != nil {
			mcpLines = append(mcpLines, "mcp: warning: "+err.Error())
		} else {
			for _, skipped := range res.Skipped {
				mcpLines = append(mcpLines, "mcp: warning: "+skipped)
			}
			for _, scfg := range res.Configs {
				srv, err := mcp.Connect(ctx, scfg, mcpOpts)
				if err != nil {
					mcpLines = append(mcpLines,
						fmt.Sprintf("mcp: warning: %s failed: %v", scfg.Name, err))
					mcpFailed = append(mcpFailed, MCPServerStatus{Name: scfg.Name, Status: "failed", Tools: []string{}, Error: err.Error()})
					continue
				}
				mcpServers = append(mcpServers, srv)
				for _, t := range mcptool.FromServer(srv) {
					reg.Register(t)
					mcpToolNames = append(mcpToolNames, t.Spec().Name)
				}
				mcpLines = append(mcpLines,
					fmt.Sprintf("mcp: %s (%s, %d tools)", scfg.Name, srv.Era(), srv.ToolCount()))
			}
		}
	}
	// Tool hooks load at Open alongside MCP — user config always applies;
	// the project file needs a pinned digest (same trust model as MCP).
	var hookRes *hooks.Result
	var hookLines []string
	if !cfg.NoHooks && cfg.Engine.Hooks == nil {
		res, err := hooks.Load(cfgDir, ws)
		if err != nil {
			hookLines = append(hookLines, "hooks: warning: "+err.Error())
		} else {
			hookRes = res
			for _, sk := range res.Skipped {
				hookLines = append(hookLines, "hooks: warning: "+sk)
			}
			for ev, list := range res.ByEvent {
				hookLines = append(hookLines,
					fmt.Sprintf("hooks: %d %s", len(list), ev))
			}
		}
	}
	models := map[string]model.Model{}
	for n, m := range cfg.Models {
		models[n] = m
	}
	if cfg.Model != nil {
		models["default"] = cfg.Model
	}
	rcfg := cfg.Engine
	rcfg.Store, rcfg.Models, rcfg.DefaultModel = st, models, "default"
	rcfg.Tools, rcfg.Workdir, rcfg.Logger = reg, ws, cfg.Logger
	rcfg.Blobs, rcfg.ResultsMount, rcfg.StateDir = blobs, cfg.Coding, stateDir
	if hookRes != nil {
		rcfg.Hooks = hooks.NewRunner(hookRes)
	}
	// OTEL: env-configured OTLP/HTTP exporter (nil when unset).
	var otelEx *otel.Exporter
	if ex, _ := otel.FromEnvFunc(getenv, "threads3"); ex != nil {
		rcfg.EventSink = ex.Sink()
		otelEx = ex
	}
	if !cfg.NoInstructions {
		rcfg.Instructions = func() ([]instructions.File, error) {
			return instructions.LoadWith(ws, cfgDir, cfg.InstructionOptions)
		}
	}
	sc := cfg.Skills
	if sc == nil && !cfg.NoSkills {
		sc = skills.Load(
			filepath.Join(ws, ".threads3", "skills"),
			filepath.Join(cfgDir, "skills"))
	}
	rcfg.Skills = sc
	mem := cfg.Memory
	if mem == nil && !cfg.NoMemory {
		// Default: project memory in the runtime store, user memory in
		// <configDir>/memories.json.
		var userStore memory.Store
		if dir := cfgDir; dir != "" {
			userStore = memory.NewFileStore(
				filepath.Join(dir, "memories.json"), memory.KindUser)
		}
		r := &memory.Router{Project: memory.NewProjectStore(st, ""), User: userStore}
		// organization rules (design 22 F6): read by every agent, written by the host
		if r.Org = cfg.OrgMemory; r.Org == nil && cfgDir != "" {
			r.Org = memory.NewFileStore(filepath.Join(cfgDir, "org-memories.json"), memory.KindOrg)
		}
		mem = r
	}
	if cfg.MemoryEmbed != nil && mem != nil {
		mem = &memory.Semantic{Store: mem, Embed: cfg.MemoryEmbed}
	}
	if mem != nil {
		rcfg.Memory = mem
	}
	// deep agents (definitions with deep capabilities) run with the deep
	// harness; sub-agent threads live in the same store
	var eng *runtime.Engine
	const deepScope = "deep-subagents"
	rcfg.SubThreadScopes = append(rcfg.SubThreadScopes, deepScope)
	var deepSaver checkpoint.Saver = storesaver.New(st, deepScope)
	if cfg.Engine.CheckpointKey != nil {
		if deepSaver, err = checkpoint.Encrypted(deepSaver, cfg.Engine.CheckpointKey); err != nil {
			return nil, err
		}
	}
	deepHost := &deep.EngineHost{Host: deep.Host{Saver: deepSaver, Models: func(n string) (model.Model, error) {
		if eng == nil {
			return nil, errors.New("local: engine not open")
		}
		return eng.ResolveModel(n)
	}, Wake: func(ctx context.Context, def agent.Definition, taskID string) {
		// a remote background task finished: the agent takes a turn on its
		// task (queued after an active run)
		if eng != nil {
			_, _ = eng.Submit(ctx, runtime.SubmitRequest{TaskID: taskID, Definition: def, Multitask: runtime.MultitaskEnqueue,
				Input: runtime.TextInput("[background task update: see the notification]")})
		}
	}, Remote: cfg.RemoteSubAgents, Agents: cfg.DeepAgents, Children: func(ctx context.Context, c tool.Call, child agent.Definition, prompt, desc, key string) tool.Result {
		return eng.RunChildTask(ctx, c, child, prompt, desc, key)
	}, Background: engineRuns{&eng}}}
	if hostCheck := cfg.Engine.CheckDefinition; hostCheck != nil {
		rcfg.CheckDefinition = func(def agent.Definition) error {
			if err := deepHost.Check(def); err != nil {
				return err
			}
			return hostCheck(def)
		}
	} else {
		rcfg.CheckDefinition = deepHost.Check
	}
	hostMW := cfg.Engine.DefinitionAgentMiddleware
	rcfg.DefinitionAgentMiddleware = func(def agent.Definition) []agentkit.Middleware {
		out := deepHost.Middleware(def)
		if hostMW != nil {
			out = append(out, hostMW(def)...)
		}
		return out
	}
	e, err := runtime.New(ctx, rcfg)
	eng = e
	if err != nil {
		closeMCP()
		st.Close()
		release()
		return nil, err
	}
	// default skill dirs are re-scanned: edits take effect without a restart
	stopSkills := func() {}
	if cfg.Skills == nil && !cfg.NoSkills {
		sctx, cancel := context.WithCancel(context.Background())
		stopSkills = cancel
		go skills.Watch(sctx, 5*time.Second, e.SetSkills,
			filepath.Join(ws, ".threads3", "skills"), filepath.Join(cfgDir, "skills"))
	}
	return &Client{
		otel:       otelEx,
		stopSkills: stopSkills,
		deepHost:   deepHost,
		Engine:     e, st: st, lk: lk, release: release,
		mcpServers: mcpServers, mcpLines: mcpLines, mcpTools: mcpToolNames,
		hooksRes: hookRes, hookLines: hookLines,
		mcpFailed: mcpFailed, skills: sc, ws: ws, cfgDir: cfgDir, noInstr: cfg.NoInstructions,
		stateDir: stateDir, mcpOpts: mcpOpts, instrOpts: cfg.InstructionOptions,
	}, nil
}

// CodingToolNames lists the built-in coding tools for Definitions,
// including the runtime-provided tools (task, skill, bash_output,
// kill_process) that the engine registers.
func CodingToolNames() []string {
	var names []string
	for _, t := range deep.CodingTools() {
		names = append(names, t.Spec().Name)
	}
	return append(names, "bash_output", "kill_process", "task", "skill",
		"memory_write", "memory_search", "memory_delete", "history_search",
		"web_fetch", "web_search")
}

// Available keeps the names the engine registry has (a preset's tool list
// minus what this instance turned off, e.g. NoWebTools / NoMemory).
func (c *Client) Available(names []string) []string {
	out := make([]string, 0, len(names))
	for _, n := range names {
		if _, ok := c.Engine.Tools().Get(n); ok {
			out = append(out, n)
		}
	}
	return out
}

// Start submits a simple text run on the default definition.
func (c *Client) Start(ctx context.Context, def agent.Definition, text, requestID string) (runtime.RunRef, error) {
	return c.Submit(ctx, runtime.SubmitRequest{
		RequestID:  requestID,
		Definition: def,
		Input:      runtime.TextInput(text),
	})
}

// Store exposes the underlying store for inspection commands.
func (c *Client) Store() store.Store { return c.st }

// Run starts a run and waits for its terminal view — Start + WaitTerminal.
func (c *Client) Run(ctx context.Context, def agent.Definition, prompt string) (runtime.RunView, error) {
	ref, err := c.Start(ctx, def, prompt, "")
	if err != nil {
		return runtime.RunView{}, err
	}
	return c.WaitTerminal(ctx, ref.RunID)
}

// Watch streams a run's events to fn until the run finishes, fn returns an
// error, or ctx ends. It wraps the engine's Watch channel.
func (c *Client) Watch(ctx context.Context, runID string, fn func(schema.Event) error) error {
	ch, err := c.Engine.Watch(ctx, runID, 0)
	if err != nil {
		return err
	}
	for ev := range ch {
		if err := fn(ev); err != nil {
			return err
		}
	}
	return nil
}

// MCPLines are the startup status lines for configured MCP servers:
// `mcp: <name> (<era>, N tools)` on success or a warning for
// skipped/untrusted/failed entries.
func (c *Client) MCPLines() []string {
	c.mcpMu.Lock()
	defer c.mcpMu.Unlock()
	return append([]string(nil), c.mcpLines...)
}

// MCPToolNames lists registered MCP tool names so Definitions can
// expose them (append to local.CodingToolNames()).
func (c *Client) MCPToolNames() []string {
	c.mcpMu.Lock()
	defer c.mcpMu.Unlock()
	return append([]string(nil), c.mcpTools...)
}

// MCPServers returns the live MCP server handles.
func (c *Client) MCPServers() []*mcp.Server {
	c.mcpMu.Lock()
	defer c.mcpMu.Unlock()
	return append([]*mcp.Server(nil), c.mcpServers...)
}

// MCPStatus reports every configured MCP server: live ones with their era,
// tool names and availability, and the ones that failed to start with the
// error.
func (c *Client) MCPStatus() []MCPServerStatus {
	c.mcpMu.Lock()
	defer c.mcpMu.Unlock()
	out := []MCPServerStatus{}
	for _, s := range c.mcpServers {
		st := MCPServerStatus{Name: s.Name(), Era: string(s.Era()), Status: "ok", Tools: []string{}}
		if !s.Available() {
			st.Status = "unavailable"
			st.Error = s.StatusLine()
		}
		for _, t := range s.ToolDefs() {
			st.Tools = append(st.Tools, t.Name)
		}
		out = append(out, st)
	}
	out = append(out, c.mcpFailed...)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ReloadMCP re-reads the MCP config files, connects new/changed
// servers and closes removed/changed ones, updating the engine's tool
// registry. Runs in flight keep working (a removed tool fails as
// unknown-tool like any other). Returns the post-reload status.
func (c *Client) ReloadMCP(ctx context.Context) ([]MCPServerStatus, error) {
	c.mcpMu.Lock()
	defer c.mcpMu.Unlock()
	res, err := mcp.Load(c.cfgDir, c.ws)
	if err != nil {
		return nil, err
	}
	canon := func(scfg mcp.ServerConfig) string {
		b, _ := json.Marshal(scfg)
		return string(b)
	}
	want := map[string]mcp.ServerConfig{}
	for _, scfg := range res.Configs {
		want[scfg.Name] = scfg
	}
	reg := c.Engine.Tools()
	var keep []*mcp.Server
	var lines []string
	var toolNames []string
	var failed []MCPServerStatus
	for _, skipped := range res.Skipped {
		lines = append(lines, "mcp: warning: "+skipped)
	}
	for _, s := range c.mcpServers {
		wcfg, ok := want[s.Name()]
		if !ok || canon(wcfg) != canon(s.Config()) {
			for _, t := range mcptool.FromServer(s) {
				reg.Remove(t.Spec().Name)
			}
			s.Close()
			continue
		}
		keep = append(keep, s)
	}
	live := map[string]bool{}
	for _, s := range keep {
		live[s.Name()] = true
	}
	var newServers []*mcp.Server
	for _, scfg := range res.Configs {
		if live[scfg.Name] {
			continue
		}
		srv, err := mcp.Connect(ctx, scfg, c.mcpOpts)
		if err != nil {
			lines = append(lines,
				fmt.Sprintf("mcp: warning: %s failed: %v", scfg.Name, err))
			failed = append(failed, MCPServerStatus{
				Name: scfg.Name, Status: "failed", Tools: []string{}, Error: err.Error()})
			continue
		}
		newServers = append(newServers, srv)
		for _, t := range mcptool.FromServer(srv) {
			reg.Put(t)
			toolNames = append(toolNames, t.Spec().Name)
		}
		lines = append(lines,
			fmt.Sprintf("mcp: %s (%s, %d tools)", scfg.Name, srv.Era(), srv.ToolCount()))
	}
	all := append(keep, newServers...)
	for _, s := range keep {
		for _, t := range mcptool.FromServer(s) {
			toolNames = append(toolNames, t.Spec().Name)
		}
	}
	c.mcpServers = all
	c.mcpFailed = failed
	c.mcpTools = toolNames
	// keep the startup lines for servers that survived intact; only the
	// changed portion gets fresh lines — keep it simple: rebuild the
	// non-warning lines per live server.
	var out []string
	for _, s := range all {
		out = append(out, fmt.Sprintf("mcp: %s (%s, %d tools)", s.Name(), s.Era(), s.ToolCount()))
	}
	c.mcpLines = append(out, lines...)
	status := []MCPServerStatus{}
	for _, s := range all {
		st := MCPServerStatus{Name: s.Name(), Era: string(s.Era()), Status: "ok", Tools: []string{}}
		if !s.Available() {
			st.Status = "unavailable"
			st.Error = s.StatusLine()
		}
		for _, t := range s.ToolDefs() {
			st.Tools = append(st.Tools, t.Name)
		}
		status = append(status, st)
	}
	status = append(status, failed...)
	sort.Slice(status, func(i, j int) bool { return status[i].Name < status[j].Name })
	return status, nil
}

// Skills returns the skill catalog the engine uses.
func (c *Client) Skills() *skills.Catalog {
	if cur := c.Engine.Skills(); cur != nil {
		return cur // reloaded
	}
	return c.skills
}

// Instructions loads the instruction files the engine injects (the same
// loader and config dir); empty when the instance runs with NoInstructions.
func (c *Client) Instructions() ([]instructions.File, error) {
	if c.noInstr {
		return nil, nil
	}
	return instructions.LoadWith(c.ws, c.cfgDir, c.instrOpts)
}

// ConfigDir is the user config directory this instance reads
// (memories.json, mcp.json, skills/).
func (c *Client) ConfigDir() string { return c.cfgDir }

// Hooks returns the loaded hook configuration result (nil when hooks
// were not loaded — NoHooks, or a caller-supplied Engine.Hooks).
func (c *Client) Hooks() *hooks.Result { return c.hooksRes }

// HookLines returns the load-status lines (skipped warnings, counts).
func (c *Client) HookLines() []string { return append([]string(nil), c.hookLines...) }

// ReloadHooks re-reads hooks.json (user + trusted project) and swaps
// the engine's runner atomically; returns the new result.
func (c *Client) ReloadHooks(ctx context.Context) (*hooks.Result, error) {
	res, err := hooks.Load(c.cfgDir, c.ws)
	if err != nil {
		return nil, err
	}
	c.hooksRes = res
	c.hookLines = c.hookLines[:0]
	for _, sk := range res.Skipped {
		c.hookLines = append(c.hookLines, "hooks: warning: "+sk)
	}
	for ev, list := range res.ByEvent {
		c.hookLines = append(c.hookLines, fmt.Sprintf("hooks: %d %s", len(list), ev))
	}
	c.Engine.SetHooks(hooks.NewRunner(res))
	return res, nil
}

// Workspace is the absolute workspace path.
func (c *Client) Workspace() string { return c.ws }

// Close shuts the engine down, stops MCP servers, closes the store and
// releases the state-dir lock / coordinator guard. Runs left in flight
// stay untouched for recovery on next Open.
func (c *Client) Close() error {
	if c.stopSkills != nil {
		c.stopSkills()
	}
	if c.otel != nil {
		defer c.otel.Close()
	}
	err := c.Engine.Close()
	c.deepHost.Close()
	for _, s := range c.mcpServers {
		s.Close()
	}
	// Release the instance guard before closing the store: the Postgres
	// guard unlocks on a connection from the store's pool.
	if c.release != nil {
		c.release()
	}
	if sterr := c.st.Close(); err == nil {
		err = sterr
	}
	return err
}

// engineRuns serves deep background tasks as engine child runs.
type engineRuns struct{ e **runtime.Engine }

func (r engineRuns) Start(ctx context.Context, c tool.Call, child agent.Definition, prompt, desc, key string) (string, error) {
	return (*r.e).StartChildTask(ctx, c, child, prompt, desc, key)
}

func (r engineRuns) Status(ctx context.Context, scope, runID string) (string, string, error) {
	return (*r.e).ChildTaskStatus(ctx, scope, runID)
}

func (r engineRuns) Update(ctx context.Context, scope, runID, text string) (string, error) {
	return (*r.e).UpdateChildTask(ctx, scope, runID, text)
}

func (r engineRuns) Cancel(ctx context.Context, scope, runID string) error {
	return (*r.e).Cancel(runtime.WithScope(ctx, scope), runID)
}
