// Package daytona runs sandboxes on Daytona (a remotebox.Driver) through
// its REST APIs on the standard library: the Daytona API creates and
// deletes sandboxes, each sandbox's Toolbox API (its toolboxProxyUrl) runs
// commands and moves files. DAYTONA_API_KEY authenticates both.
package daytona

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
	"strings"
	"time"

	"github.com/threads3/framework/integrations/sandbox/remotebox"
)

// Environment selects Daytona sandboxes ("daytona:net" with network).
const Environment = "daytona"

// Config configures the driver.
type Config struct {
	APIKey string
	// APIURL defaults to https://app.daytona.io/api.
	APIURL string
	// Snapshot names the sandbox image (default: Daytona's default
	// snapshot); Target the region; CPU / Memory / Disk (GB) the size.
	Snapshot, Target  string
	CPU, Memory, Disk int
	// Organization sets X-Daytona-Organization-ID (JWT credentials).
	Organization string
	HTTPClient   *http.Client
	// StartTimeout bounds waiting for a new sandbox (default 3m).
	StartTimeout time.Duration
}

// Driver is Daytona as a remotebox.Driver.
type Driver struct {
	cfg Config
	api *remotebox.HTTP
}

// New returns a driver for cfg.
func New(cfg Config) *Driver {
	if cfg.APIURL == "" {
		cfg.APIURL = "https://app.daytona.io/api"
	}
	if cfg.StartTimeout <= 0 {
		cfg.StartTimeout = 3 * time.Minute
	}
	h := &remotebox.HTTP{Provider: "daytona", BaseURL: cfg.APIURL, Token: cfg.APIKey, Client: cfg.HTTPClient}
	if cfg.Organization != "" {
		h.Header = map[string]string{"X-Daytona-Organization-ID": cfg.Organization}
	}
	return &Driver{cfg: cfg, api: h}
}

// Name implements remotebox.Driver.
func (d *Driver) Name() string { return "Daytona" }

type sandboxView struct {
	ID              string `json:"id"`
	State           string `json:"state"`
	ErrorReason     string `json:"errorReason"`
	ToolboxProxyURL string `json:"toolboxProxyUrl"`
}

// Create implements remotebox.Driver: the sandbox stops after TTL without
// activity and is deleted when it stops.
func (d *Driver) Create(ctx context.Context, o remotebox.CreateOptions) (remotebox.Instance, error) {
	body := map[string]any{"labels": o.Labels, "networkBlockAll": !o.Internet, "autoDeleteInterval": 0,
		"autoStopInterval": max(1, int(o.TTL.Minutes()+0.5))}
	for k, v := range map[string]any{"snapshot": d.cfg.Snapshot, "target": d.cfg.Target} {
		if v != "" {
			body[k] = v
		}
	}
	for k, v := range map[string]int{"cpu": d.cfg.CPU, "memory": d.cfg.Memory, "disk": d.cfg.Disk} {
		if v > 0 {
			body[k] = v
		}
	}
	var sb sandboxView
	if err := d.api.Do(ctx, http.MethodPost, "/sandbox", body, "", &sb); err != nil {
		return nil, err
	}
	box := &sandbox{d: d, id: sb.ID}
	deadline := time.Now().Add(d.cfg.StartTimeout)
	for sb.State != "started" {
		switch sb.State {
		case "error", "build_failed", "destroyed", "destroying":
			_ = box.Kill(context.Background())
			return nil, fmt.Errorf("daytona: sandbox %s %s: %s", sb.ID, sb.State, sb.ErrorReason)
		}
		if time.Now().After(deadline) {
			_ = box.Kill(context.Background())
			return nil, fmt.Errorf("daytona: sandbox %s not started after %s (state %s)", sb.ID, d.cfg.StartTimeout, sb.State)
		}
		select {
		case <-ctx.Done():
			_ = box.Kill(context.Background())
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
		if err := d.api.Do(ctx, http.MethodGet, "/sandbox/"+url.PathEscape(sb.ID), nil, "", &sb); err != nil {
			return nil, err
		}
	}
	if sb.ToolboxProxyURL == "" {
		var p struct {
			URL string `json:"url"`
		}
		if err := d.api.Do(ctx, http.MethodGet, "/sandbox/"+url.PathEscape(sb.ID)+"/toolbox-proxy-url", nil, "", &p); err != nil {
			return nil, err
		}
		sb.ToolboxProxyURL = p.URL
	}
	box.toolbox = strings.TrimRight(sb.ToolboxProxyURL, "/") + "/" + url.PathEscape(sb.ID)
	return box, nil
}

type sandbox struct {
	d       *Driver
	id      string
	toolbox string
}

func (s *sandbox) ID() string { return s.id }

func status(err error) int {
	var ae *remotebox.APIError
	if errors.As(err, &ae) {
		return ae.Status
	}
	return 0
}

// gone checks the sandbox after a failed toolbox call.
func (s *sandbox) gone(err error) error {
	if err == nil {
		return nil
	}
	if st := status(err); st == http.StatusNotFound || st == http.StatusGone || st == http.StatusBadGateway || st == http.StatusServiceUnavailable {
		if s.Keepalive(context.Background(), 0) != nil {
			return fmt.Errorf("%w: %w", remotebox.ErrGone, err)
		}
	}
	return err
}

// Exec implements remotebox.Instance (no streaming: the output arrives
// when the command ends).
func (s *sandbox) Exec(ctx context.Context, cmd, cwd string, out func([]byte)) (remotebox.ExecResult, error) {
	body := map[string]any{"command": "bash -lc " + remotebox.ShQuote(cmd), "cwd": cwd, "timeout": 3600}
	if dl, ok := ctx.Deadline(); ok {
		body["timeout"] = max(1, int(time.Until(dl).Seconds()+0.5))
	}
	var r struct {
		ExitCode int    `json:"exitCode"`
		Result   string `json:"result"`
	}
	err := s.d.api.Do(ctx, http.MethodPost, s.toolbox+"/process/execute", body, "", &r)
	switch {
	case ctx.Err() != nil || status(err) == http.StatusRequestTimeout:
		return remotebox.ExecResult{TimedOut: true}, nil
	case err != nil:
		return remotebox.ExecResult{}, s.gone(err)
	}
	if out != nil && r.Result != "" {
		out([]byte(r.Result))
	}
	return remotebox.ExecResult{ExitCode: r.ExitCode}, nil
}

// ReadFile implements remotebox.Instance.
func (s *sandbox) ReadFile(ctx context.Context, p string) ([]byte, error) {
	var data []byte
	err := s.d.api.Do(ctx, http.MethodGet, s.toolbox+"/files/download?"+url.Values{"path": {p}}.Encode(), nil, "", &data)
	if st := status(err); st == http.StatusNotFound || st == http.StatusBadRequest && strings.Contains(strings.ToLower(err.Error()), "no such file") {
		if s.Keepalive(context.Background(), 0) == nil {
			return nil, fs.ErrNotExist
		}
	}
	return data, s.gone(err)
}

// WriteFile implements remotebox.Instance (parent directories created
// first).
func (s *sandbox) WriteFile(ctx context.Context, p string, data []byte) error {
	if dir := path.Dir(p); dir != "/" {
		if _, err := s.Exec(ctx, "mkdir -p "+remotebox.ShQuote(dir), "/", nil); err != nil {
			return err
		}
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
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
	return s.gone(s.d.api.Do(ctx, http.MethodPost, s.toolbox+"/files/upload-v2?"+url.Values{"path": {p}}.Encode(), &buf, mw.FormDataContentType(), nil))
}

// Keepalive implements remotebox.Instance: a started sandbox stays (its
// auto-stop counts from the last activity); any other state is gone.
func (s *sandbox) Keepalive(ctx context.Context, _ time.Duration) error {
	var sb sandboxView
	err := s.d.api.Do(ctx, http.MethodGet, "/sandbox/"+url.PathEscape(s.id), nil, "", &sb)
	if st := status(err); st == http.StatusNotFound {
		return fmt.Errorf("%w: sandbox %s", remotebox.ErrGone, s.id)
	}
	if err != nil {
		return err
	}
	if sb.State != "started" {
		return fmt.Errorf("%w: sandbox %s is %s", remotebox.ErrGone, s.id, sb.State)
	}
	return nil
}

// Kill implements remotebox.Instance.
func (s *sandbox) Kill(ctx context.Context) error {
	err := s.d.api.Do(ctx, http.MethodDelete, "/sandbox/"+url.PathEscape(s.id), nil, "", nil)
	if status(err) == http.StatusNotFound {
		return nil
	}
	return err
}

var _ remotebox.Driver = (*Driver)(nil)
