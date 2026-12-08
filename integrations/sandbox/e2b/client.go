// Package e2b runs agent tool calls in E2B cloud sandboxes (Firecracker
// microVMs, https://e2b.dev) — one sandbox per task, created on first use,
// killed after it idles — through E2B's public HTTP API only (no SDK): the
// platform API creates/extends/kills sandboxes, envd's Connect-protocol
// process RPC runs commands and its /files endpoint reads and writes files.
package e2b

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// EnvdPort is the port envd listens on inside a sandbox.
const EnvdPort = "49983"

// Client talks to the E2B platform API and to sandboxes' envd.
type Client struct {
	APIKey string
	// APIURL defaults to https://api.e2b.app; SandboxURL (envd proxy) to
	// https://sandbox.<domain> from the create response (domain default
	// e2b.app). Both are overridable for self-hosted E2B and tests.
	APIURL     string
	SandboxURL string
	HTTP       *http.Client
}

// Sandbox is a running sandbox handle.
type Sandbox struct {
	ID    string
	token string // envd access token (never logged)
	host  string // envd base URL
}

func (c *Client) http() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

func (c *Client) apiURL() string {
	if c.APIURL != "" {
		return strings.TrimRight(c.APIURL, "/")
	}
	return "https://api.e2b.app"
}

// APIError is a non-2xx answer of the platform API or envd.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("e2b: HTTP %d: %s", e.Status, e.Message) }

// NotFound reports a sandbox that no longer exists (killed or expired).
func NotFound(err error) bool {
	var ae *APIError
	if !errors.As(err, &ae) {
		return false
	}
	// envd answers 404 for a missing file; the proxy's "sandbox not found" is 502
	return ae.Status == http.StatusBadGateway || (ae.Status == http.StatusNotFound && strings.Contains(strings.ToLower(ae.Message), "sandbox"))
}

func apiErr(resp *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	msg := strings.TrimSpace(string(b))
	var env struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(b, &env) == nil && env.Message != "" {
		msg = env.Message
	}
	return &APIError{Status: resp.StatusCode, Message: msg}
}

func (c *Client) api(ctx context.Context, method, path string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.apiURL()+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("X-API-Key", c.APIKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return apiErr(resp)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

// CreateOptions configures a new sandbox.
type CreateOptions struct {
	Template string        // default "base"
	TTL      time.Duration // sandbox time to live (extended on use)
	Internet bool
	Metadata map[string]string
}

// Create starts a sandbox.
func (c *Client) Create(ctx context.Context, o CreateOptions) (*Sandbox, error) {
	if o.Template == "" {
		o.Template = "base"
	}
	body := map[string]any{"templateID": o.Template, "timeout": int(o.TTL.Seconds()), "allow_internet_access": o.Internet}
	if len(o.Metadata) > 0 {
		body["metadata"] = o.Metadata
	}
	var r struct {
		SandboxID       string  `json:"sandboxID"`
		EnvdAccessToken string  `json:"envdAccessToken"`
		Domain          *string `json:"domain"`
	}
	if err := c.api(ctx, http.MethodPost, "/v2/sandboxes", body, &r); err != nil {
		return nil, err
	}
	host := c.SandboxURL
	if host == "" {
		d := "e2b.app"
		if r.Domain != nil && *r.Domain != "" {
			d = *r.Domain
		}
		host = "https://sandbox." + d
	}
	return &Sandbox{ID: r.SandboxID, token: r.EnvdAccessToken, host: strings.TrimRight(host, "/")}, nil
}

// SetTimeout resets the sandbox's time to live.
func (c *Client) SetTimeout(ctx context.Context, id string, ttl time.Duration) error {
	return c.api(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(id)+"/timeout", map[string]any{"timeout": int(ttl.Seconds())}, nil)
}

// Kill stops a sandbox (an already gone sandbox is not an error).
func (c *Client) Kill(ctx context.Context, id string) error {
	err := c.api(ctx, http.MethodDelete, "/sandboxes/"+url.PathEscape(id), nil, nil)
	if NotFound(err) {
		return nil
	}
	return err
}

func (c *Client) envdReq(ctx context.Context, sb *Sandbox, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, sb.host+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("E2b-Sandbox-Id", sb.ID)
	req.Header.Set("E2b-Sandbox-Port", EnvdPort)
	if sb.token != "" {
		req.Header.Set("X-Access-Token", sb.token)
	}
	return req, nil
}

// ReadFile returns a file's bytes.
func (c *Client) ReadFile(ctx context.Context, sb *Sandbox, path string) ([]byte, error) {
	req, err := c.envdReq(ctx, sb, http.MethodGet, "/files?"+url.Values{"path": {path}}.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, apiErr(resp)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, (64<<20)+1))
	if err != nil {
		return nil, err
	}
	// ReadFile must be exact. Silently truncating at the transfer cap would
	// make callers — especially patch rollback snapshots — treat a prefix as
	// the complete original file and later corrupt user data while restoring.
	if len(data) > 64<<20 {
		return nil, errors.New("e2b: file exceeds the 64 MiB read limit")
	}
	return data, nil
}

// WriteFile creates or replaces a file (parent directories included).
func (c *Client) WriteFile(ctx context.Context, sb *Sandbox, path string, data []byte) error {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("file", path[strings.LastIndex(path, "/")+1:])
	if err != nil {
		return err
	}
	if _, err := fw.Write(data); err != nil {
		return err
	}
	if err := mw.Close(); err != nil {
		return err
	}
	req, err := c.envdReq(ctx, sb, http.MethodPost, "/files?"+url.Values{"path": {path}}.Encode(), &buf)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := c.http().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return apiErr(resp)
	}
	return nil
}

// ExecResult is a finished command.
type ExecResult struct {
	ExitCode int
	TimedOut bool
}

// Exec runs `bash -lc cmd` in cwd, passing output chunks to onOut in
// arrival order (stdout and stderr interleaved). The ctx deadline bounds
// the command.
func (c *Client) Exec(ctx context.Context, sb *Sandbox, cmd, cwd string, onOut func([]byte)) (ExecResult, error) {
	msg := map[string]any{"process": map[string]any{"cmd": "/bin/bash", "args": []string{"-l", "-c", cmd}, "cwd": cwd}, "stdin": false}
	payload, _ := json.Marshal(msg)
	frame := make([]byte, 5, 5+len(payload))
	binary.BigEndian.PutUint32(frame[1:], uint32(len(payload)))
	frame = append(frame, payload...)
	req, err := c.envdReq(ctx, sb, http.MethodPost, "/process.Process/Start", bytes.NewReader(frame))
	if err != nil {
		return ExecResult{}, err
	}
	req.Header.Set("Content-Type", "application/connect+json")
	req.Header.Set("Connect-Protocol-Version", "1")
	if dl, ok := ctx.Deadline(); ok {
		req.Header.Set("Connect-Timeout-Ms", strconv.FormatInt(time.Until(dl).Milliseconds(), 10))
	}
	resp, err := c.http().Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ExecResult{TimedOut: true}, nil
		}
		return ExecResult{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ExecResult{}, apiErr(resp)
	}
	res := ExecResult{ExitCode: -1}
	hdr := make([]byte, 5)
	for {
		if _, err := io.ReadFull(resp.Body, hdr); err != nil {
			if ctx.Err() != nil {
				return ExecResult{TimedOut: true}, nil
			}
			if errors.Is(err, io.EOF) {
				return res, nil
			}
			return res, err
		}
		n := binary.BigEndian.Uint32(hdr[1:])
		if n > 16<<20 {
			return res, errors.New("e2b: oversized frame")
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(resp.Body, body); err != nil {
			if ctx.Err() != nil {
				return ExecResult{TimedOut: true}, nil
			}
			return res, err
		}
		if hdr[0]&2 != 0 { // end of stream
			var end struct {
				Error *struct{ Code, Message string } `json:"error"`
			}
			_ = json.Unmarshal(body, &end)
			if end.Error != nil {
				if end.Error.Code == "deadline_exceeded" || ctx.Err() != nil {
					return ExecResult{TimedOut: true}, nil
				}
				return res, fmt.Errorf("e2b: %s: %s", end.Error.Code, end.Error.Message)
			}
			return res, nil
		}
		var ev struct {
			Event struct {
				Data *struct {
					Stdout string `json:"stdout"`
					Stderr string `json:"stderr"`
				} `json:"data"`
				End *struct {
					ExitCode int `json:"exitCode"`
				} `json:"end"`
			} `json:"event"`
		}
		if json.Unmarshal(body, &ev) != nil {
			continue
		}
		if d := ev.Event.Data; d != nil && onOut != nil {
			for _, s := range []string{d.Stdout, d.Stderr} {
				if s == "" {
					continue
				}
				if b, err := base64.StdEncoding.DecodeString(s); err == nil {
					onOut(b)
				}
			}
		}
		if e := ev.Event.End; e != nil {
			res.ExitCode = e.ExitCode
		}
	}
}
