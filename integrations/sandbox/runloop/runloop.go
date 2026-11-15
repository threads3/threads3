// Package runloop runs sandboxes on Runloop devboxes (a remotebox.Driver)
// through its REST API on the standard library. RUNLOOP_API_KEY
// authenticates.
package runloop

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"mime/multipart"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/framework/integrations/sandbox/remotebox"
)

// Environment selects Runloop devboxes ("runloop:net" with network).
const Environment = "runloop"

// Config configures the driver.
type Config struct {
	APIKey string
	// BaseURL defaults to https://api.runloop.ai.
	BaseURL string
	// Blueprint names the devbox image (default: Runloop's default).
	Blueprint string
	// OfflinePolicy is a network policy id blocking egress, applied to
	// devboxes created without internet (Runloop devboxes have network
	// unless a policy says otherwise).
	OfflinePolicy string
	HTTPClient    *http.Client
	// StartTimeout bounds waiting for a new devbox (default 5m).
	StartTimeout time.Duration
}

// Driver is Runloop as a remotebox.Driver.
type Driver struct {
	cfg Config
	api *remotebox.HTTP
}

// New returns a driver for cfg.
func New(cfg Config) *Driver {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.runloop.ai"
	}
	if cfg.StartTimeout <= 0 {
		cfg.StartTimeout = 5 * time.Minute
	}
	return &Driver{cfg: cfg, api: &remotebox.HTTP{Provider: "runloop", BaseURL: cfg.BaseURL, Token: cfg.APIKey, Client: cfg.HTTPClient}}
}

// Name implements remotebox.Driver.
func (d *Driver) Name() string { return "Runloop" }

type devboxView struct {
	ID            string `json:"id"`
	Status        string `json:"status"`
	FailureReason string `json:"failure_reason"`
}

// Create implements remotebox.Driver: the devbox shuts down after TTL
// idle.
func (d *Driver) Create(ctx context.Context, o remotebox.CreateOptions) (remotebox.Instance, error) {
	idle := max(60, int(o.TTL.Seconds()))
	launch := map[string]any{"keep_alive_time_seconds": idle, "after_idle": map[string]any{"idle_time_seconds": idle, "on_idle": "shutdown"}}
	if !o.Internet && d.cfg.OfflinePolicy != "" {
		launch["network_policy_id"] = d.cfg.OfflinePolicy
	}
	body := map[string]any{"metadata": o.Labels, "launch_parameters": launch}
	if d.cfg.Blueprint != "" {
		body["blueprint_name"] = d.cfg.Blueprint
	}
	var v devboxView
	if err := d.api.Do(ctx, http.MethodPost, "/v1/devboxes", body, "", &v); err != nil {
		return nil, err
	}
	box := &devbox{d: d, id: v.ID}
	deadline := time.Now().Add(d.cfg.StartTimeout)
	for v.Status != "running" {
		switch v.Status {
		case "failure", "shutdown":
			return nil, fmt.Errorf("runloop: devbox %s %s: %s", v.ID, v.Status, v.FailureReason)
		}
		if time.Now().After(deadline) {
			_ = box.Kill(context.Background())
			return nil, fmt.Errorf("runloop: devbox %s not running after %s (status %s)", v.ID, d.cfg.StartTimeout, v.Status)
		}
		select {
		case <-ctx.Done():
			_ = box.Kill(context.Background())
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
		if err := d.api.Do(ctx, http.MethodGet, "/v1/devboxes/"+url.PathEscape(v.ID), nil, "", &v); err != nil {
			return nil, err
		}
	}
	return box, nil
}

type devbox struct {
	d  *Driver
	id string
}

func (b *devbox) ID() string           { return b.id }
func (b *devbox) url(op string) string { return "/v1/devboxes/" + url.PathEscape(b.id) + "/" + op }

func status(err error) int {
	var ae *remotebox.APIError
	if errors.As(err, &ae) {
		return ae.Status
	}
	return 0
}

func (b *devbox) gone(err error) error {
	if err == nil {
		return nil
	}
	if st := status(err); st >= 400 && b.Keepalive(context.Background(), 0) != nil {
		return fmt.Errorf("%w: %w", remotebox.ErrGone, err)
	}
	return err
}

// Exec implements remotebox.Instance: execute_sync under coreutils
// timeout for a deadline (no streaming: the output arrives at the end).
func (b *devbox) Exec(ctx context.Context, cmd, cwd string, out func([]byte)) (remotebox.ExecResult, error) {
	command := "bash -lc " + remotebox.ShQuote(cmd)
	dl, hasDeadline := ctx.Deadline()
	if hasDeadline {
		command = "timeout -s KILL " + strconv.Itoa(max(1, int(time.Until(dl).Seconds()+0.5))) + " " + command
	}
	command = "cd " + remotebox.ShQuote(cwd) + " && " + command
	// the request outlives the command's own timeout by a little
	rctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	if hasDeadline {
		var c2 context.CancelFunc
		rctx, c2 = context.WithDeadline(rctx, dl.Add(15*time.Second))
		defer c2()
	}
	stop := context.AfterFunc(ctx, func() {
		if !hasDeadline || time.Until(dl) > time.Second { // cancelled, not timed out
			cancel()
		}
	})
	defer stop()
	var r struct {
		ExitStatus int    `json:"exit_status"`
		Stdout     string `json:"stdout"`
		Stderr     string `json:"stderr"`
	}
	err := b.d.api.Do(rctx, http.MethodPost, b.url("execute_sync"), map[string]any{"command": command}, "", &r)
	switch {
	case err != nil && ctx.Err() != nil:
		return remotebox.ExecResult{TimedOut: true}, nil
	case err != nil:
		return remotebox.ExecResult{}, b.gone(err)
	}
	if out != nil {
		for _, s := range []string{r.Stdout, r.Stderr} {
			if s != "" {
				out([]byte(s))
			}
		}
	}
	if hasDeadline && r.ExitStatus == 137 && time.Until(dl) < time.Second {
		return remotebox.ExecResult{ExitCode: 137, TimedOut: true}, nil
	}
	return remotebox.ExecResult{ExitCode: r.ExitStatus}, nil
}

// ReadFile implements remotebox.Instance.
func (b *devbox) ReadFile(ctx context.Context, p string) ([]byte, error) {
	var data []byte
	err := b.d.api.Do(ctx, http.MethodPost, b.url("download_file"), map[string]any{"path": p}, "", &data)
	if err != nil && (status(err) == http.StatusNotFound || strings.Contains(strings.ToLower(err.Error()), "no such file") || strings.Contains(strings.ToLower(err.Error()), "not found")) {
		if b.Keepalive(context.Background(), 0) == nil {
			return nil, fs.ErrNotExist
		}
	}
	return data, b.gone(err)
}

// WriteFile implements remotebox.Instance (parent directories created
// first).
func (b *devbox) WriteFile(ctx context.Context, p string, data []byte) error {
	if dir := path.Dir(p); dir != "/" {
		if _, err := b.Exec(ctx, "mkdir -p "+remotebox.ShQuote(dir), "/", nil); err != nil {
			return err
		}
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("path", p); err != nil {
		return err
	}
	fw, err := mw.CreateFormFile("file", path.Base(p))
	if err != nil {
		return err
	}
	if _, err := fw.Write(data); err != nil {
		return err
	}
	if err := mw.Close(); err != nil {
		return err
	}
	return b.gone(b.d.api.Do(ctx, http.MethodPost, b.url("upload_file"), &buf, mw.FormDataContentType(), nil))
}

// Keepalive implements remotebox.Instance.
func (b *devbox) Keepalive(ctx context.Context, _ time.Duration) error {
	var v devboxView
	err := b.d.api.Do(ctx, http.MethodGet, "/v1/devboxes/"+url.PathEscape(b.id), nil, "", &v)
	switch {
	case status(err) == http.StatusNotFound:
		return fmt.Errorf("%w: devbox %s", remotebox.ErrGone, b.id)
	case err != nil:
		return err
	case v.Status != "running":
		return fmt.Errorf("%w: devbox %s is %s", remotebox.ErrGone, b.id, v.Status)
	}
	return b.d.api.Do(ctx, http.MethodPost, b.url("keep_alive"), map[string]any{}, "", nil)
}

// Kill implements remotebox.Instance.
func (b *devbox) Kill(ctx context.Context) error {
	err := b.d.api.Do(ctx, http.MethodPost, b.url("shutdown"), map[string]any{}, "", nil)
	if status(err) == http.StatusNotFound {
		return nil
	}
	return err
}

var _ remotebox.Driver = (*Driver)(nil)
