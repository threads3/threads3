// Package docker runs sandboxes as local Docker or Podman containers
// through their CLI (a remotebox.Driver): one long-lived container per
// sandbox, commands via `exec`, files streamed over stdin/stdout. By
// default containers have no network, drop every capability, cannot gain
// privileges and are limited in processes; the engine's executor reaps
// idle ones. Works wherever the CLI does (Linux, macOS, Windows), so it
// also covers hosts without Seatbelt / bubblewrap.
package docker

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/integrations/sandbox/remotebox"
)

// Environment selects Docker sandboxes ("docker:net" with network).
const Environment = "docker"

// DefaultImage has bash and the GNU tools the coding tools use.
const DefaultImage = "docker.io/library/debian:bookworm-slim"

// Config configures the driver.
type Config struct {
	// Binary is the CLI: "docker", "podman" or a path (default
	// $THREADS3_CONTAINER_CLI, else docker, else podman on PATH).
	Binary string
	Image  string // default DefaultImage
	// Memory ("2g"), CPUs ("2") and PIDs (default 512) limit a container.
	Memory, CPUs string
	PIDs         int
	// Privileged keeps the image's default capabilities (installing
	// packages as root needs them); off = --cap-drop ALL.
	Privileged bool
	// RunArgs are extra `run` arguments (volumes, runtime, user).
	RunArgs []string
	// Env is exported in the container (never logged).
	Env map[string]string
}

// Driver is the container CLI as a remotebox.Driver.
type Driver struct {
	cfg  Config
	once sync.Once
	bin  string
	err  error
}

// New returns a driver for cfg.
func New(cfg Config) *Driver {
	if cfg.Image == "" {
		cfg.Image = DefaultImage
	}
	if cfg.PIDs <= 0 {
		cfg.PIDs = 512
	}
	return &Driver{cfg: cfg}
}

// Name implements remotebox.Driver.
func (d *Driver) Name() string { return "Docker" }

func (d *Driver) binary() (string, error) {
	d.once.Do(func() {
		cands := []string{d.cfg.Binary}
		if d.cfg.Binary == "" {
			cands = []string{os.Getenv("THREADS3_CONTAINER_CLI"), "docker", "podman"}
		}
		for _, c := range cands {
			if c == "" {
				continue
			}
			if p, err := exec.LookPath(c); err == nil {
				d.bin = p
				return
			}
		}
		d.err = errors.New("docker: no container CLI found (install docker or podman, or set THREADS3_CONTAINER_CLI)")
	})
	return d.bin, d.err
}

// cli runs the CLI; stdout/stderr are returned separately.
func (d *Driver) cli(ctx context.Context, stdin []byte, args ...string) (stdout, stderr []byte, code int, err error) {
	bin, err := d.binary()
	if err != nil {
		return nil, nil, 0, err
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	var o, e bytes.Buffer
	cmd.Stdout, cmd.Stderr = &o, &e
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	err = cmd.Run()
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return o.Bytes(), e.Bytes(), ee.ExitCode(), nil
	}
	return o.Bytes(), e.Bytes(), 0, err
}

// Create implements remotebox.Driver.
func (d *Driver) Create(ctx context.Context, o remotebox.CreateOptions) (remotebox.Instance, error) {
	args := []string{"run", "-d", "--init", "--label", "threads3.sandbox=1", "--pids-limit", strconv.Itoa(d.cfg.PIDs)}
	if !o.Internet {
		args = append(args, "--network", "none")
	}
	if !d.cfg.Privileged {
		args = append(args, "--cap-drop", "ALL", "--security-opt", "no-new-privileges")
	}
	if d.cfg.Memory != "" {
		args = append(args, "--memory", d.cfg.Memory)
	}
	if d.cfg.CPUs != "" {
		args = append(args, "--cpus", d.cfg.CPUs)
	}
	for _, k := range slices.Sorted(maps.Keys(o.Labels)) {
		args = append(args, "--label", k+"="+o.Labels[k])
	}
	for _, k := range slices.Sorted(maps.Keys(d.cfg.Env)) {
		args = append(args, "--env", k) // value from our environment below, not the command line
	}
	args = append(args, d.cfg.RunArgs...)
	args = append(args, d.cfg.Image, "sleep", "infinity")
	bin, err := d.binary()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = os.Environ()
	for k, v := range d.cfg.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("docker: run %s: %v: %s", d.cfg.Image, err, strings.TrimSpace(errb.String()))
	}
	id := strings.TrimSpace(out.String())
	if i := strings.LastIndexByte(id, '\n'); i >= 0 { // pull progress before the id
		id = id[i+1:]
	}
	if id == "" {
		return nil, errors.New("docker: run returned no container id")
	}
	return &container{d: d, id: id}, nil
}

type container struct {
	d  *Driver
	id string
}

func (c *container) ID() string { return c.id }

// gone checks whether a failed CLI call means the container is gone.
func (c *container) gone(stderr []byte) error {
	s := strings.ToLower(string(stderr))
	if !strings.Contains(s, "no such container") && !strings.Contains(s, "is not running") && !strings.Contains(s, "no container with") {
		return nil
	}
	return fmt.Errorf("%w: container %s", remotebox.ErrGone, c.id[:min(12, len(c.id))])
}

// Exec implements remotebox.Instance. A deadline runs the command under
// coreutils timeout inside the container (killing the CLI alone would
// leave it running); cancellation signals the command's process group.
func (c *container) Exec(ctx context.Context, cmd, cwd string, out func([]byte)) (remotebox.ExecResult, error) {
	bin, err := c.d.binary()
	if err != nil {
		return remotebox.ExecResult{}, err
	}
	tag := randHex()
	script := `echo $$ > /tmp/.t3-` + tag + `.pid; exec "$@"`
	inner := []string{"bash", "-lc", cmd}
	deadline, hasDeadline := ctx.Deadline()
	if hasDeadline {
		secs := max(1, int(time.Until(deadline).Seconds()+0.5))
		inner = append([]string{"timeout", "-s", "KILL", strconv.Itoa(secs)}, inner...)
	}
	args := append([]string{"exec", "-w", cwd, c.id, "sh", "-c", script, "sh"}, inner...)
	// the CLI outlives ctx by a few seconds so the in-container timeout
	// reports first
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	proc := exec.CommandContext(runCtx, bin, args...)
	w := &streamWriter{out: out}
	var stderr bytes.Buffer
	proc.Stdout = w
	proc.Stderr = &teeWriter{w: w, copy: &stderr}
	if err := proc.Start(); err != nil {
		return remotebox.ExecResult{}, err
	}
	done := make(chan error, 1)
	go func() { done <- proc.Wait() }()
	var werr error
	select {
	case werr = <-done:
	case <-ctx.Done():
		kctx, kcancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, _, _, _ = c.d.cli(kctx, nil, "exec", c.id, "sh", "-c", `p=$(cat /tmp/.t3-`+tag+`.pid 2>/dev/null) && kill -KILL -- -$p $p 2>/dev/null; rm -f /tmp/.t3-`+tag+`.pid`)
		kcancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			cancel()
			<-done
		}
		return remotebox.ExecResult{TimedOut: true}, nil
	}
	_, _, _, _ = c.d.cli(context.Background(), nil, "exec", c.id, "rm", "-f", "/tmp/.t3-"+tag+".pid")
	code := 0
	var ee *exec.ExitError
	switch {
	case errors.As(werr, &ee):
		code = ee.ExitCode()
	case werr != nil:
		return remotebox.ExecResult{}, werr
	}
	if code != 0 {
		if g := c.gone(stderr.Bytes()); g != nil {
			return remotebox.ExecResult{}, g
		}
	}
	if hasDeadline && code == 137 && time.Until(deadline) < time.Second {
		return remotebox.ExecResult{ExitCode: code, TimedOut: true}, nil
	}
	return remotebox.ExecResult{ExitCode: code}, nil
}

// ReadFile implements remotebox.Instance.
func (c *container) ReadFile(ctx context.Context, path string) ([]byte, error) {
	out, stderr, code, err := c.d.cli(ctx, nil, "exec", c.id, "sh", "-c", `test -f "$1" || exit 44; cat -- "$1"`, "sh", path)
	switch {
	case err != nil:
		return nil, err
	case code == 44:
		return nil, fs.ErrNotExist
	case code != 0:
		if g := c.gone(stderr); g != nil {
			return nil, g
		}
		return nil, fmt.Errorf("docker: read %s: %s", path, strings.TrimSpace(string(stderr)))
	}
	return out, nil
}

// WriteFile implements remotebox.Instance.
func (c *container) WriteFile(ctx context.Context, path string, data []byte) error {
	_, stderr, code, err := c.d.cli(ctx, data, "exec", "-i", c.id, "sh", "-c", `mkdir -p "$(dirname "$1")" && cat > "$1"`, "sh", path)
	if err != nil {
		return err
	}
	if code != 0 {
		if g := c.gone(stderr); g != nil {
			return g
		}
		return fmt.Errorf("docker: write %s: %s", path, strings.TrimSpace(string(stderr)))
	}
	return nil
}

// Keepalive implements remotebox.Instance: containers do not expire; it
// reports a stopped or removed one as gone.
func (c *container) Keepalive(ctx context.Context, _ time.Duration) error {
	out, stderr, code, err := c.d.cli(ctx, nil, "inspect", "-f", "{{.State.Running}}", c.id)
	if err != nil {
		return err
	}
	if code != 0 || strings.TrimSpace(string(out)) != "true" {
		return fmt.Errorf("%w: container %s: %s", remotebox.ErrGone, c.id[:min(12, len(c.id))], strings.TrimSpace(string(stderr)))
	}
	return nil
}

// Kill implements remotebox.Instance.
func (c *container) Kill(ctx context.Context) error {
	_, stderr, code, err := c.d.cli(ctx, nil, "rm", "-f", c.id)
	if err != nil {
		return err
	}
	if code != 0 && c.gone(stderr) == nil {
		return fmt.Errorf("docker: rm %s: %s", c.id, strings.TrimSpace(string(stderr)))
	}
	return nil
}

func randHex() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// streamWriter forwards chunks to out (serialized: stdout and stderr
// share it).
type streamWriter struct {
	mu  sync.Mutex
	out func([]byte)
}

func (w *streamWriter) Write(p []byte) (int, error) {
	if w.out != nil {
		w.mu.Lock()
		w.out(bytes.Clone(p))
		w.mu.Unlock()
	}
	return len(p), nil
}

// teeWriter writes to w and keeps a bounded copy (CLI errors).
type teeWriter struct {
	w    *streamWriter
	copy *bytes.Buffer
}

func (t *teeWriter) Write(p []byte) (int, error) {
	if t.copy.Len() < 64<<10 {
		t.copy.Write(p)
	}
	return t.w.Write(p)
}

var _ remotebox.Driver = (*Driver)(nil)
