// Package serveapp is the composition root of `threads3 serve`: flags,
// store, local engine, triggers, A2A and the HTTP server. It is exported
// so other binaries (e.g. the developer platform) can reuse the exact
// same wiring and customize it through a hook instead of copying it.
package serveapp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/threads3/framework/a2a"
	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/store/mysql"
	"github.com/threads3/framework/integrations/store/postgres"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/remote"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/server"
	"github.com/threads3/framework/trigger"
	"github.com/threads3/framework/version"
)

// Env is everything a hook may inspect or customize before the HTTP
// server is built.
type Env struct {
	Workspace  string
	StateDir   string
	Addr       string
	ModelLabel string
	// Store describes the state backend ("sqlite", "postgres", ...).
	Store string
	// DSNEnv names the environment variable holding the engine store DSN
	// ("" for file backends). Consumers should read the DSN from
	// os.Getenv(DSNEnv) — the value is never stored on Env itself.
	DSNEnv string
	// MultiInstance: --multi-instance (several instances share the
	// PostgreSQL store; hosts must not take single-instance locks).
	MultiInstance bool
	Model         model.Model
	// Models is the model catalog (the default model first).
	Models []ModelInfo
	// Client holds the engine (Client.Engine) and, through
	// Client.Engine.Tools(), the tool registry.
	Client *local.Client
	// Server is mutable until Main calls server.New.
	Server   *server.Config
	Triggers *trigger.Manager
	Log      *slog.Logger
	// A2A reports whether the A2A binding was enabled by flags.
	A2A bool
	// PublicURL is the --public-url flag ("" when unset).
	PublicURL string
	// Banner lines are printed after the standard startup banner.
	Banner []string
	// OnClose callbacks run on shutdown, before the engine closes.
	OnClose []func()
	// Wrap, when set by the hook, wraps the finished server handler
	// (e.g. an authentication layer in front of the server's own).
	Wrap func(http.Handler) http.Handler
}

// ModelInfo describes one catalog model.
type ModelInfo struct {
	Name     string `json:"name"`
	Label    string `json:"label"`
	Provider string `json:"provider"`
	Model    string `json:"model"`
	Default  bool   `json:"default,omitempty"`
	// Vision marks models that accept image input (set in the catalog file).
	Vision bool `json:"vision,omitempty"`
	// Pricing is the optional price list (USD per million tokens) used for cost estimates.
	Pricing *Pricing `json:"pricing,omitempty"`
}

// Pricing is a model's price in USD per million tokens.
type Pricing struct {
	InputPerMTok      float64 `json:"input_per_mtok"`
	OutputPerMTok     float64 `json:"output_per_mtok"`
	CacheReadPerMTok  float64 `json:"cache_read_per_mtok"`
	CacheWritePerMTok float64 `json:"cache_write_per_mtok,omitempty"`
}

// catalogEntry is one element of the --model-catalog JSON file. Keys are
// never stored there: they come from the environment via
// presets.ResolveProvider.
type catalogEntry struct {
	Name     string   `json:"name"`
	Provider string   `json:"provider"`
	Model    string   `json:"model"`
	Label    string   `json:"label"`
	BaseURL  string   `json:"base_url,omitempty"`
	Vision   bool     `json:"vision,omitempty"`
	Pricing  *Pricing `json:"pricing,omitempty"`
}

// LoadModelCatalog reads a catalog file and builds its models. Entries
// whose provider cannot be resolved (e.g. a missing API key) are skipped
// and reported in warnings.
func LoadModelCatalog(path string, getenv func(string) string) (models map[string]model.Model, infos []ModelInfo, warnings []string, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, nil, err
	}
	var entries []catalogEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, nil, nil, fmt.Errorf("model catalog %s: %w", path, err)
	}
	models = map[string]model.Model{}
	seen := map[string]bool{}
	for _, e := range entries {
		if e.Name == "" || e.Name == "default" || seen[e.Name] {
			return nil, nil, nil, fmt.Errorf("model catalog: invalid or duplicate name %q", e.Name)
		}
		seen[e.Name] = true
		spec, err := presets.ResolveProvider(getenv, e.Provider, e.Model, e.BaseURL, "")
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("model %q skipped: %v", e.Name, err))
			continue
		}
		models[e.Name] = presets.BuildModel(spec)
		label := e.Label
		if label == "" {
			label = e.Name
		}
		infos = append(infos, ModelInfo{Name: e.Name, Label: label, Provider: e.Provider, Model: spec.Model, Vision: e.Vision, Pricing: e.Pricing})
	}
	return models, infos, warnings, nil
}

// Options customizes Main beyond the plain serve behaviour.
type Options struct {
	// ExtraFlags registers caller flags on the serve FlagSet.
	ExtraFlags func(*flag.FlagSet)
	// PreOpen runs after flags and the model catalog are resolved but
	// before the engine opens, so it can add tools or a SubAgentSource
	// to cfg. Tools that need the engine should bind it late (from the
	// Hook's Env).
	PreOpen func(pre *PreEnv) error
	// Hook runs once everything is built, before server.New.
	Hook func(*Env) error
	// Stop, when closed, shuts the server down like SIGTERM does (for
	// embedders that run several servers in one process).
	Stop <-chan struct{}
	// OptionalDefaultModel lets the server start when the default
	// provider cannot be resolved (no API key): the default model then
	// refuses every call with capability_missing, and models registered
	// by the host (catalog, run-time providers) work as usual.
	OptionalDefaultModel bool
	// Ready, when set, is called once the server accepts connections with
	// its actual address (--addr may use port 0) and bearer token.
	Ready func(addr, token string)
	// Agents builds the server's named agents once the engine is open (its
	// MCP tools known); nil = {"coding": presets.CodingDefinition(...)}.
	// Run requests, triggers and A2A reference them by name.
	Agents func(AgentsEnv) map[string]agent.Definition
	// A2A picks the agent --a2a exposes and its card; zero = the coding
	// agent ("coding", else the only agent).
	A2A A2AOptions
	// Out receives the startup banner and status lines (nil = os.Stdout;
	// io.Discard silences them).
	Out io.Writer
	// NoDevices disables remote execution devices (<state-dir>/devices.json,
	// /v1/devices, /v1/device/*).
	NoDevices bool
}

// AgentsEnv is what Options.Agents may use.
type AgentsEnv struct {
	// Mode and Sandbox are the --mode / --sandbox flags.
	Mode    policy.Mode
	Sandbox sandbox.Mode
	Client  *local.Client
}

// A2AOptions describe the agent served over A2A.
type A2AOptions struct {
	Agent             string
	Name, Description string
	// A2UI configures the A2UI extension (nil: detected from the agent).
	A2UI *a2a.A2UIConfig
}

// AddrFile is written to the state dir while a server runs: its listen
// address, so local tools (threads3-app acp) can find it.
const AddrFile = "server.addr"

// PreEnv is what PreOpen may inspect and mutate.
type PreEnv struct {
	Workspace string
	StateDir  string
	Models    []ModelInfo
	// Config is the local.Config about to be opened.
	Config *local.Config
}

// multiFlag collects a repeatable string flag.
type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

// ValidateListenAddr rejects non-loopback addresses unless allowRemote.
func ValidateListenAddr(addr string, allowRemote bool) error {
	if allowRemote {
		return nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid --addr %q: %w", addr, err)
	}
	if host == "" || strings.EqualFold(host, "localhost") {
		return nil
	}
	if ip, err := netip.ParseAddr(host); err == nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("refusing non-loopback address %q without --allow-remote", addr)
}

// LoadOrCreateToken reads the bearer token file, creating it with 0600
// permissions and 32 random hex bytes when missing.
func LoadOrCreateToken(path string) (string, error) {
	if b, err := os.ReadFile(path); err == nil {
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return "", fmt.Errorf("token file %s is empty", path)
		}
		return tok, nil
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	tok := hex.EncodeToString(raw)
	if _, err := f.WriteString(tok + "\n"); err != nil {
		f.Close()
		return "", err
	}
	return tok, f.Close()
}

func parseSandbox(v string) (sandbox.Mode, error) {
	switch sandbox.Mode(v) {
	case sandbox.ModeNone, sandbox.ModeReadOnly, sandbox.ModeWorkspaceWrite:
		return sandbox.Mode(v), nil
	default:
		return "", fmt.Errorf("invalid --sandbox %q (want none|read-only|workspace-write)", v)
	}
}

// Main parses serve flags from args and runs until SIGINT/SIGTERM.
// extraFlags (may be nil) registers caller flags on the same FlagSet
// before parsing. hook (may be nil) runs after everything is built and
// before server.New; it may mutate env.Server (AgentSource, Mounts,
// Public, CORSOrigins) and call env.Triggers.SetResolver. A hook error
// aborts startup.
func Main(args []string, extraFlags func(*flag.FlagSet), hook func(*Env) error) error {
	return MainWith(args, Options{ExtraFlags: extraFlags, Hook: hook})
}

// MainWith is Main with the full Options.
func MainWith(args []string, opts Options) error {
	extraFlags, hook := opts.ExtraFlags, opts.Hook
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:7433", "listen address")
	allowRemote := fs.Bool("allow-remote", false, "permit non-loopback listen addresses")
	var cors multiFlag
	fs.Var(&cors, "cors-origin", "allowed Origin (repeatable)")
	tokenFile := fs.String("token-file", "", "bearer token file (default <state-dir>/server.token)")
	workspace := fs.String("w", ".", "workspace dir")
	stateDir := fs.String("state-dir", "", "state dir (default <workspace>/.threads3)")
	mode := fs.String("mode", "auto-edit", "policy mode: suggest|auto-edit|full-auto|plan")
	fs.StringVar(mode, "a", "auto-edit", "alias of -mode")
	sandboxFlag := fs.String("sandbox", "workspace-write", "sandbox mode: none|read-only|workspace-write")
	provider := fs.String("provider", "", "anthropic | openai | <compat name>")
	modelName := fs.String("m", "", "model name (THREADS3_MODEL)")
	baseURL := fs.String("base-url", "", "api base url (OPENAI_BASE_URL)")
	openaiAPI := fs.String("openai-api", "", "openai wire api: chat|responses (THREADS3_OPENAI_API; default responses for api.openai.com, chat for custom base urls)")
	storeKind := fs.String("store", "sqlite", "state store: sqlite|postgres|mysql (prototype)")
	multi := fs.Bool("multi-instance", false, "with --store postgres: several instances share the store and execute runs together (design 20)")
	dsnEnv := fs.String("dsn-env", "THREADS3_DATABASE_URL", "env var holding the Postgres/MySQL DSN (never logged)")
	a2aOn := fs.Bool("a2a", false, "expose the coding agent over A2A (JSON-RPC at /a2a/v1, card at /.well-known/agent-card.json)")
	catalogPath := fs.String("model-catalog", "", "JSON file listing extra models [{name,provider,model,label}] (keys come from env)")
	publicURL := fs.String("public-url", "", "externally reachable base URL advertised in the A2A agent card (default http://<addr>)")
	if extraFlags != nil {
		extraFlags(fs)
	}
	fs.Parse(args)
	sbMode, err := parseSandbox(*sandboxFlag)
	if err != nil {
		return err
	}

	if err := ValidateListenAddr(*addr, *allowRemote); err != nil {
		return err
	}
	spec, resolveErr := presets.ResolveProvider(os.Getenv, *provider, *modelName, *baseURL, *openaiAPI)
	mdl, defaultInfo, modelLabel, err := resolveDefault(spec, resolveErr, opts.OptionalDefaultModel)
	if err != nil {
		return err
	}
	if resolveErr != nil {
		fmt.Fprintln(out, unconfiguredWarning(resolveErr))
	}
	ws, err := filepath.Abs(*workspace)
	if err != nil {
		return err
	}
	// Remote execution: devices register against this server and run
	// tool calls for runs bound to them (design 11).
	sd := *stateDir
	if sd == "" {
		sd = filepath.Join(ws, ".threads3")
	}
	var hub *remote.Hub
	if !opts.NoDevices {
		devReg, err := remote.OpenRegistry(filepath.Join(sd, "devices.json"))
		if err != nil {
			return err
		}
		hub = remote.NewHub(devReg)
	}
	catalog := []ModelInfo{defaultInfo}
	var extraModels map[string]model.Model
	if *catalogPath != "" {
		ms, infos, warns, err := LoadModelCatalog(*catalogPath, os.Getenv)
		if err != nil {
			return err
		}
		for _, w := range warns {
			fmt.Fprintln(out, "warning:", w)
		}
		extraModels = ms
		// the default model inherits `vision` from a catalog entry for the same model
		for _, in := range infos {
			if in.Vision && in.Model == catalog[0].Model {
				catalog[0].Vision = true
			}
		}
		catalog = append(catalog, infos...)
	}
	lcfg := local.Config{
		Models:    extraModels,
		Workspace: ws, StateDir: *stateDir,
		Model: mdl, Coding: true, Engine: runtime.Config{SandboxRoots: presets.SandboxRoots()},
	}
	if hub != nil { // never a typed nil in the interface
		lcfg.Engine.Remote = hub
	}
	var storeDesc string
	if *multi && *storeKind != "postgres" {
		return fmt.Errorf("--multi-instance requires --store postgres")
	}
	switch *storeKind {
	case "postgres":
		dsn := os.Getenv(*dsnEnv)
		if dsn == "" {
			return fmt.Errorf("--store postgres requires a DSN in $%s", *dsnEnv)
		}
		pgs, err := postgres.Open(context.Background(), dsn)
		if err != nil {
			return err
		}
		if *multi {
			// several engines share the store: per-epoch heartbeats
			// instead of the single-coordinator lock (design 20)
			lcfg.Store, lcfg.Engine.MultiInstance = pgs, true
			storeDesc = "postgres" // hosts compare it; multi-instance is Env.MultiInstance
			break
		}
		// The advisory lock is the multi-process coordinator guard: the
		// engine shuts down when `lost` closes.
		release, lost, err := pgs.AcquireGuard(context.Background(), "threads3:"+ws)
		if err != nil {
			pgs.Close()
			return err
		}
		lcfg.Store, lcfg.Engine.Guard, lcfg.ReleaseGuard = pgs, lost, release
		storeDesc = "postgres"
	case "mysql":
		dsn := os.Getenv(*dsnEnv)
		if dsn == "" {
			return fmt.Errorf("--store mysql requires a DSN in $%s (e.g. user:pass@tcp(host:3306)/threads3)", *dsnEnv)
		}
		ms, err := mysql.Open(context.Background(), dsn)
		if err != nil {
			return err
		}
		release, lost, err := ms.AcquireGuard(context.Background(), "threads3:"+ws)
		if err != nil {
			ms.Close()
			return err
		}
		lcfg.Store, lcfg.Engine.Guard, lcfg.ReleaseGuard = ms, lost, release
		storeDesc = "mysql (prototype)"
	case "sqlite", "":
		storeDesc = "sqlite"
	default:
		return fmt.Errorf("invalid --store %q (want sqlite|postgres|mysql)", *storeKind)
	}
	if opts.PreOpen != nil {
		if err := opts.PreOpen(&PreEnv{Workspace: ws, StateDir: sd, Models: catalog, Config: &lcfg}); err != nil {
			return err
		}
	}
	cli, err := local.Open(context.Background(), lcfg)
	if err != nil {
		return err
	}

	tokPath := *tokenFile
	if tokPath == "" {
		tokPath = filepath.Join(sd, "server.token")
	}
	token, err := LoadOrCreateToken(tokPath)
	if err != nil {
		cli.Close()
		return err
	}

	// listen before the hook so Env.Addr is the real address (port 0 works)
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		cli.Close()
		return err
	}
	*addr = ln.Addr().String()
	var agents map[string]agent.Definition
	if opts.Agents != nil {
		agents = opts.Agents(AgentsEnv{Mode: policy.Mode(*mode), Sandbox: sbMode, Client: cli})
	} else {
		coding := presets.CodingDefinition(policy.Mode(*mode), sbMode, cli.MCPToolNames()...)
		coding.Tools = cli.Available(coding.Tools)
		agents = map[string]agent.Definition{"coding": coding}
	}
	var a2aSrv *a2a.Server
	if *a2aOn {
		a2aDef, name, desc, err := a2aAgent(agents, opts.A2A)
		if err != nil {
			ln.Close()
			cli.Close()
			return err
		}
		base := *publicURL
		if base == "" {
			base = "http://" + *addr
		}
		// push notifications (A2A §4.3): webhooks per task, persisted in the state dir
		pusher, perr := a2a.NewPusher(a2a.PusherConfig{Engine: cli.Engine, Path: filepath.Join(sd, "a2a-push.json")})
		if perr != nil {
			ln.Close()
			cli.Close()
			return perr
		}
		pusher.Start()
		defer pusher.Close()
		a2aSrv = a2a.New(a2a.Config{Engine: cli.Engine, Agent: a2aDef, Push: pusher,
			Name: name, Version: version.Version, Description: desc, A2UI: opts.A2A.A2UI,
			URL: strings.TrimRight(base, "/") + "/a2a/v1"})
	}
	// Triggers: cron/interval schedules and webhooks start runs of the
	// server's agents without a user present.
	trig, err := trigger.Open(filepath.Join(sd, "triggers.json"), cli.Engine, agents, nil)
	if err != nil {
		ln.Close()
		cli.Close()
		return err
	}
	env := &Env{
		Workspace: ws, StateDir: sd, Addr: *addr,
		ModelLabel: modelLabel, Store: storeDesc, DSNEnv: *dsnEnv, MultiInstance: *multi,
		Model: mdl, Models: catalog, Client: cli, Triggers: trig,
		Log: slog.Default(), A2A: *a2aOn, PublicURL: *publicURL,
		Server: &server.Config{
			Engine:      cli.Engine,
			A2A:         a2aSrv,
			Triggers:    trig,
			Agents:      agents,
			Token:       token,
			CORSOrigins: cors,
			Devices:     hub,
		},
	}
	addrFile := filepath.Join(sd, AddrFile)
	shutdown := func() {
		ln.Close()
		if b, err := os.ReadFile(addrFile); err == nil && string(b) == *addr {
			os.Remove(addrFile)
		}
		for i := len(env.OnClose) - 1; i >= 0; i-- {
			env.OnClose[i]()
		}
		cli.Close()
	}
	if hook != nil {
		if err := hook(env); err != nil {
			shutdown()
			return err
		}
	}
	var handler http.Handler = server.New(*env.Server)
	if env.Wrap != nil {
		handler = env.Wrap(handler)
	}
	srv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	fmt.Fprintf(out, "threads3 serve | addr=%s | workspace=%s | store=%s | %s\n",
		*addr, ws, storeDesc, modelLabel)
	fmt.Fprintf(out, "sandbox: %s\n", sandbox.Describe(sandbox.Default(), sbMode, false))
	for _, line := range cli.MCPLines() {
		fmt.Fprintln(out, line)
	}
	fmt.Fprintln(out, "warning: no TLS — put a TLS-terminating reverse proxy in front for remote use")
	fmt.Fprintf(out, "bearer token: %s\n", tokPath)
	for _, line := range env.Banner {
		fmt.Fprintln(out, line)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if opts.Stop != nil {
		go func() {
			select {
			case <-opts.Stop:
				stop()
			case <-ctx.Done():
			}
		}()
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	_ = os.WriteFile(addrFile, []byte(*addr), 0o600)
	if opts.Ready != nil {
		opts.Ready(*addr, token)
	}
	go trig.Run(ctx, 15*time.Second)
	select {
	case <-ctx.Done():
		fmt.Fprintln(out, "\nshutting down…")
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
		shutdown()
	case err := <-errCh:
		shutdown()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	return nil
}

// a2aAgent resolves the agent --a2a serves and its card text.
func a2aAgent(agents map[string]agent.Definition, o A2AOptions) (agent.Definition, string, string, error) {
	name := o.Agent
	if name == "" {
		if _, ok := agents["coding"]; ok {
			name = "coding"
		} else if len(agents) == 1 {
			for n := range agents {
				name = n
			}
		}
	}
	def, ok := agents[name]
	if !ok {
		return agent.Definition{}, "", "", fmt.Errorf("--a2a: no agent %q (set serveapp.Options.A2A.Agent)", name)
	}
	title, desc := o.Name, o.Description
	if title == "" && name == "coding" && o.Agent == "" {
		title, desc = "threads3 coding agent", "General-purpose coding agent: reads, edits and tests code in its workspace."
	}
	if title == "" {
		title = name
	}
	return def, title, desc, nil
}
