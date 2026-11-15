package e2b

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/sandbox/remotebox"
)

// Environment is the agent.Definition.Environment that selects E2B;
// "e2b:net" also allows the sandbox to reach the internet.
const (
	Environment    = "e2b"
	EnvironmentNet = "e2b" + remotebox.NetSuffix
)

// IsEnvironment reports whether env selects an E2B sandbox.
func IsEnvironment(env string) bool { return env == Environment || env == EnvironmentNet }

// Tools are the coding tools that run inside the sandbox.
var Tools = remotebox.Tools

// Config configures an Executor.
type Config struct {
	Client   *Client
	Template string        // E2B template (default "base")
	Idle     time.Duration // kill a task's sandbox after this idle time (default 10m)
	Max      int           // concurrently live sandboxes (default 20)
	Workdir  string        // working directory in the sandbox (default /home/user/workspace)
	Log      *slog.Logger
}

// Executor implements runtime.RemoteExecutor over E2B microVMs (one per
// scope, task and environment).
type Executor = remotebox.Executor

// New returns an executor and starts its idle reaper.
func New(cfg Config) *Executor {
	return remotebox.NewExecutor(remotebox.Config{Driver: Driver(cfg.Client, cfg.Template), Idle: cfg.Idle, Max: cfg.Max, Workdir: cfg.Workdir, Log: cfg.Log})
}

// Driver is E2B as a remotebox.Driver (template "" = "base").
func Driver(c *Client, template string) remotebox.Driver { return driver{c: c, template: template} }

type driver struct {
	c        *Client
	template string
}

func (driver) Name() string { return "E2B" }

func (d driver) Create(ctx context.Context, o remotebox.CreateOptions) (remotebox.Instance, error) {
	sb, err := d.c.Create(ctx, CreateOptions{Template: d.template, TTL: o.TTL, Internet: o.Internet, Metadata: o.Labels})
	if err != nil {
		return nil, err
	}
	return instance{c: d.c, sb: sb}, nil
}

type instance struct {
	c  *Client
	sb *Sandbox
}

// gone maps "the sandbox no longer exists" to remotebox.ErrGone.
func gone(err error) error {
	if NotFound(err) {
		return fmt.Errorf("%w: %w", remotebox.ErrGone, err)
	}
	return err
}

func (i instance) ID() string { return i.sb.ID }

func (i instance) Exec(ctx context.Context, cmd, cwd string, out func([]byte)) (remotebox.ExecResult, error) {
	r, err := i.c.Exec(ctx, i.sb, cmd, cwd, out)
	return remotebox.ExecResult{ExitCode: r.ExitCode, TimedOut: r.TimedOut}, gone(err)
}

func (i instance) ReadFile(ctx context.Context, path string) ([]byte, error) {
	data, err := i.c.ReadFile(ctx, i.sb, path)
	if fileMissing(err) {
		return nil, fs.ErrNotExist
	}
	return data, gone(err)
}

func (i instance) WriteFile(ctx context.Context, path string, data []byte) error {
	return gone(i.c.WriteFile(ctx, i.sb, path, data))
}

func (i instance) Keepalive(ctx context.Context, ttl time.Duration) error {
	return gone(i.c.SetTimeout(ctx, i.sb.ID, ttl))
}

func (i instance) Kill(ctx context.Context) error { return i.c.Kill(ctx, i.sb.ID) }

// fileMissing: envd's answer for a missing file (not a missing sandbox).
func fileMissing(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && (ae.Status == http.StatusNotFound || ae.Status == http.StatusBadRequest) && !NotFound(err) &&
		!strings.Contains(strings.ToLower(ae.Message), "sandbox")
}

// DeepProvider serves deep agents' sandboxes (deep.SandboxProvider): one
// E2B sandbox per key (thread or agent, deep.SandboxConfig.Scope). Virtual
// paths ("/src/main.go") live under Root inside the sandbox.
type DeepProvider struct {
	Client   *Client
	Template string        // default "base"
	TTL      time.Duration // default 30m, extended by every reopen
	Internet bool
	Root     string // default /home/user/workspace

	once sync.Once
	p    *remotebox.DeepProvider
}

func (p *DeepProvider) inner() *remotebox.DeepProvider {
	p.once.Do(func() {
		p.p = &remotebox.DeepProvider{Driver: Driver(p.Client, p.Template), TTL: p.TTL, Internet: p.Internet, Root: p.Root}
	})
	return p.p
}

// Open returns key's sandbox, creating it (fresh) when none is live.
func (p *DeepProvider) Open(ctx context.Context, key string) (deep.Sandbox, bool, error) {
	return p.inner().Open(ctx, key)
}

// Close kills key's sandbox.
func (p *DeepProvider) Close(ctx context.Context, key string) error { return p.inner().Close(ctx, key) }

var _ deep.SandboxProvider = (*DeepProvider)(nil)
