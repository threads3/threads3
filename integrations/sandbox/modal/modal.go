// Package modal runs sandboxes on Modal (a remotebox.Driver) through
// Modal's official Go SDK. It is a module of its own so the framework
// does not depend on the SDK (beta, gRPC); import it only to use Modal.
// Credentials: MODAL_TOKEN_ID / MODAL_TOKEN_SECRET or ~/.modal.toml (the
// SDK's resolution).
package modal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
	"sync"
	"time"

	modalsdk "github.com/modal-labs/modal-client/go"

	"github.com/threads3/framework/integrations/sandbox/remotebox"
)

// Environment selects Modal sandboxes ("modal:net" with network).
const Environment = "modal"

// Config configures the driver.
type Config struct {
	// Client is a Modal client (nil = modalsdk.NewClient: environment or
	// ~/.modal.toml credentials).
	Client *modalsdk.Client
	// App holds the sandboxes (created if missing; default
	// "threads3-sandboxes"); Environment is the Modal environment.
	App, Environment string
	// Image is a registry image with bash and GNU tools (default
	// debian:bookworm-slim).
	Image string
	// CPU (cores) and MemoryMiB request resources (0 = Modal's default).
	CPU       float64
	MemoryMiB int
	// MaxLifetime bounds a sandbox (default 24h, Modal's maximum); idle
	// sandboxes end after the executor's TTL.
	MaxLifetime time.Duration
}

// Driver is Modal as a remotebox.Driver.
type Driver struct {
	cfg  Config
	mu   sync.Mutex
	app  *modalsdk.App
	init error
}

// New returns a driver; the client is created on first use when nil.
func New(cfg Config) *Driver {
	if cfg.App == "" {
		cfg.App = "threads3-sandboxes"
	}
	if cfg.Image == "" {
		cfg.Image = "debian:bookworm-slim"
	}
	if cfg.MaxLifetime <= 0 {
		cfg.MaxLifetime = 24 * time.Hour
	}
	return &Driver{cfg: cfg}
}

// Name implements remotebox.Driver.
func (d *Driver) Name() string { return "Modal" }

func (d *Driver) client(ctx context.Context) (*modalsdk.Client, *modalsdk.App, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.app != nil {
		return d.cfg.Client, d.app, nil
	}
	if d.cfg.Client == nil {
		c, err := modalsdk.NewClient()
		if err != nil {
			return nil, nil, fmt.Errorf("modal: %w", err)
		}
		d.cfg.Client = c
	}
	app, err := d.cfg.Client.Apps.FromName(ctx, d.cfg.App, &modalsdk.AppFromNameParams{Environment: d.cfg.Environment, CreateIfMissing: true})
	if err != nil {
		return nil, nil, fmt.Errorf("modal: app %s: %w", d.cfg.App, err)
	}
	d.app = app
	return d.cfg.Client, app, nil
}

// Create implements remotebox.Driver.
func (d *Driver) Create(ctx context.Context, o remotebox.CreateOptions) (remotebox.Instance, error) {
	c, app, err := d.client(ctx)
	if err != nil {
		return nil, err
	}
	image := c.Images.FromRegistry(d.cfg.Image, nil)
	params := &modalsdk.SandboxCreateParams{Command: []string{"sleep", "infinity"}, BlockNetwork: !o.Internet,
		Timeout: d.cfg.MaxLifetime, IdleTimeout: o.TTL, Tags: o.Labels, CPU: d.cfg.CPU, MemoryMiB: d.cfg.MemoryMiB}
	sb, err := c.Sandboxes.Create(ctx, app, image, params)
	if err != nil {
		return nil, fmt.Errorf("modal: create sandbox: %w", err)
	}
	return &sandbox{sb: sb}, nil
}

type sandbox struct{ sb *modalsdk.Sandbox }

func (s *sandbox) ID() string { return s.sb.SandboxID }

// gone maps an error of a finished or unknown sandbox to ErrGone.
func (s *sandbox) gone(err error) error {
	if err == nil {
		return nil
	}
	var nf modalsdk.NotFoundError
	if errors.As(err, &nf) {
		return fmt.Errorf("%w: %w", remotebox.ErrGone, err)
	}
	pctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if code, perr := s.sb.Poll(pctx, nil); code != nil || errors.As(perr, &nf) {
		return fmt.Errorf("%w: %w", remotebox.ErrGone, err)
	}
	return err
}

// Exec implements remotebox.Instance.
func (s *sandbox) Exec(ctx context.Context, cmd, cwd string, out func([]byte)) (remotebox.ExecResult, error) {
	params := &modalsdk.SandboxExecParams{Workdir: cwd}
	if dl, ok := ctx.Deadline(); ok {
		params.Timeout = max(time.Second, time.Until(dl))
	}
	p, err := s.sb.Exec(ctx, []string{"bash", "-lc", cmd}, params)
	if err != nil {
		if ctx.Err() != nil {
			return remotebox.ExecResult{TimedOut: true}, nil
		}
		return remotebox.ExecResult{}, s.gone(err)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, r := range []io.Reader{p.Stdout, p.Stderr} {
		wg.Go(func() {
			buf := make([]byte, 32<<10)
			for {
				n, err := r.Read(buf)
				if n > 0 && out != nil {
					mu.Lock()
					out(append([]byte(nil), buf[:n]...))
					mu.Unlock()
				}
				if err != nil {
					return
				}
			}
		})
	}
	code, err := p.Wait(ctx, nil)
	wg.Wait()
	var te modalsdk.SandboxTimeoutError
	switch {
	case ctx.Err() != nil || errors.As(err, &te):
		return remotebox.ExecResult{TimedOut: true}, nil
	case err != nil:
		return remotebox.ExecResult{}, s.gone(err)
	}
	return remotebox.ExecResult{ExitCode: code}, nil
}

// ReadFile implements remotebox.Instance.
func (s *sandbox) ReadFile(ctx context.Context, p string) ([]byte, error) {
	data, err := s.sb.Filesystem.ReadBytes(ctx, p, nil)
	var nf modalsdk.SandboxFilesystemNotFoundError
	var isDir modalsdk.SandboxFilesystemIsADirectoryError
	if errors.As(err, &nf) || errors.As(err, &isDir) {
		return nil, fs.ErrNotExist
	}
	return data, s.gone(err)
}

// WriteFile implements remotebox.Instance.
func (s *sandbox) WriteFile(ctx context.Context, p string, data []byte) error {
	if dir := path.Dir(p); dir != "/" {
		if err := s.sb.Filesystem.MakeDirectory(ctx, dir, nil); err != nil && !strings.Contains(strings.ToLower(err.Error()), "exist") {
			return s.gone(err)
		}
	}
	return s.gone(s.sb.Filesystem.WriteBytes(ctx, data, p, nil))
}

// Keepalive implements remotebox.Instance: activity keeps a Modal
// sandbox alive (IdleTimeout); it reports a finished one as gone.
func (s *sandbox) Keepalive(ctx context.Context, _ time.Duration) error {
	code, err := s.sb.Poll(ctx, nil)
	var nf modalsdk.NotFoundError
	switch {
	case errors.As(err, &nf) || code != nil:
		return fmt.Errorf("%w: sandbox %s", remotebox.ErrGone, s.sb.SandboxID)
	case err != nil:
		return err
	}
	return nil
}

// Kill implements remotebox.Instance.
func (s *sandbox) Kill(ctx context.Context) error {
	_, err := s.sb.Terminate(ctx, nil)
	var nf modalsdk.NotFoundError
	if errors.As(err, &nf) {
		return nil
	}
	return err
}

var _ remotebox.Driver = (*Driver)(nil)
