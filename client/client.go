// Package client is the Go counterpart of the HTTP API (§4.4): it mirrors
// the engine's methods over the wire, decodes server errors into
// *schema.Error and auto-reconnects the SSE event stream.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/internal/sse"
	"github.com/threads3/threads3/memory"
	"github.com/threads3/threads3/runtime"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
)

// Client talks to a threads3 server.
type Client struct {
	base  string
	token string
	hc    *http.Client
}

// New builds a client for baseURL (e.g. "http://127.0.0.1:7433") using a
// Bearer token. A nil token sends no Authorization header (useful behind
// a server.Authenticate override).
func New(baseURL, token string) *Client {
	return &Client{base: baseURL, token: token, hc: http.DefaultClient}
}

// NewWithHTTPClient injects a custom http.Client (tests, proxies).
func NewWithHTTPClient(baseURL, token string, hc *http.Client) *Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	return &Client{base: baseURL, token: token, hc: hc}
}

func (c *Client) do(ctx context.Context, method, path string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return decodeError(resp)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}

// decodeError maps an error response back into a *schema.Error,
// preserving Code and Retryable.
func decodeError(resp *http.Response) error {
	var env struct {
		Error struct {
			Code      schema.Code `json:"code"`
			Message   string      `json:"message"`
			Retryable bool        `json:"retryable"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err == nil && env.Error.Code != "" {
		return &schema.Error{
			Code:        env.Error.Code,
			Message:     env.Error.Message,
			Retryable:   env.Error.Retryable,
			EffectKnown: true,
		}
	}
	return &schema.Error{
		Code:        schema.CodeInternal,
		Message:     fmt.Sprintf("HTTP %d", resp.StatusCode),
		EffectKnown: true,
	}
}

// Submit creates a run; req.Definition.Name selects the named agent on
// the server and RequestID maps to the Idempotency-Key header.
func (c *Client) Submit(ctx context.Context, req runtime.SubmitRequest) (runtime.RunRef, error) {
	body := map[string]any{
		"agent": req.Definition.Name,
		"input": req.Input,
	}
	if req.TaskID != "" {
		body["task_id"] = req.TaskID
	}
	if req.Definition.Environment != "" {
		body["environment"] = req.Definition.Environment
	}
	httpReq, err := c.request(ctx, http.MethodPost, "/v1/runs", body)
	if err != nil {
		return runtime.RunRef{}, err
	}
	if req.RequestID != "" {
		httpReq.Header.Set("Idempotency-Key", req.RequestID)
	}
	var ref runtime.RunRef
	if err := c.roundTrip(httpReq, &ref); err != nil {
		return runtime.RunRef{}, err
	}
	return ref, nil
}

func (c *Client) request(ctx context.Context, method, path string, body any) (*http.Request, error) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	return req, nil
}

func (c *Client) roundTrip(req *http.Request, out any) error {
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return decodeError(resp)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}

// Get returns the run snapshot.
func (c *Client) Get(ctx context.Context, runID string) (runtime.RunView, error) {
	var v runtime.RunView
	err := c.do(ctx, http.MethodGet, "/v1/runs/"+runID, nil, &v)
	return v, err
}

// History lists the run's fork points (user messages, tool results,
// committed root graph steps).
func (c *Client) History(ctx context.Context, runID string) ([]runtime.HistoryPoint, error) {
	var out struct {
		Points []runtime.HistoryPoint `json:"points"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/runs/"+runID+"/history", nil, &out)
	return out.Points, err
}

// ListRuns returns the newest runs.
func (c *Client) ListRuns(ctx context.Context, limit int) ([]store.RunRecord, error) {
	var out struct {
		Runs []store.RunRecord `json:"runs"`
	}
	err := c.do(ctx, http.MethodGet,
		"/v1/runs?limit="+strconv.Itoa(limit), nil, &out)
	return out.Runs, err
}

// ReadEvents pages persisted events (JSON, no streaming).
func (c *Client) ReadEvents(ctx context.Context, runID string, afterSeq int64, limit int) ([]schema.Event, error) {
	var out struct {
		Events []schema.Event `json:"events"`
	}
	err := c.do(ctx, http.MethodGet,
		fmt.Sprintf("/v1/runs/%s/events?after_seq=%d", runID, afterSeq), nil, &out)
	return out.Events, err
}

// Steer injects input into an active run; returns the input id used.
func (c *Client) Steer(ctx context.Context, in runtime.SteerInput) error {
	if in.InputID == "" {
		in.InputID = id.New("in")
	}
	return c.do(ctx, http.MethodPost,
		"/v1/runs/"+in.RunID+"/inputs",
		map[string]any{"input_id": in.InputID, "input": in.Content}, nil)
}

// Enqueue queues follow-up input on a task.
func (c *Client) Enqueue(ctx context.Context, in runtime.EnqueueInput) (runtime.RunRef, error) {
	if in.InputID == "" {
		in.InputID = id.New("in")
	}
	var out struct {
		RunID string `json:"run_id"`
	}
	err := c.do(ctx, http.MethodPost,
		"/v1/tasks/"+in.TaskID+"/inputs",
		map[string]any{"input_id": in.InputID, "input": in.Content}, &out)
	return runtime.RunRef{TaskID: in.TaskID, RunID: out.RunID}, err
}

// ContinueTask re-activates a held task.
func (c *Client) ContinueTask(ctx context.Context, taskID string) (runtime.RunRef, error) {
	var out struct {
		RunID string `json:"run_id"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/tasks/"+taskID+"/continue", nil, &out)
	return runtime.RunRef{TaskID: taskID, RunID: out.RunID}, err
}

// Cancel requests run cancellation.
// ProvideInput supplies a value to a waiting graph interrupt node.
func (c *Client) ProvideInput(ctx context.Context, runID, node string, value json.RawMessage) error {
	var out any
	return c.do(ctx, "POST", "/v1/runs/"+runID+"/graph-input",
		map[string]any{"node": node, "value": value}, &out)
}

func (c *Client) Cancel(ctx context.Context, runID string) error {
	return c.do(ctx, http.MethodPost, "/v1/runs/"+runID+"/cancel", nil, nil)
}

// Decide resolves a pending approval.
func (c *Client) Decide(ctx context.Context, d runtime.Decision) error {
	body := map[string]any{
		"approve":            d.Approve,
		"expected_version":   d.ExpectedVersion,
		"expected_args_hash": d.ExpectedArgsHash,
	}
	if len(d.Input) > 0 {
		body["input"] = d.Input
	}
	if d.Message != "" {
		body["message"] = d.Message
	}
	if d.Respond {
		body["respond"] = true
	}
	return c.do(ctx, http.MethodPost, "/v1/approvals/"+d.CallID+"/decisions", body, nil)
}

// ResolveOperation resolves an unknown-effect call and returns the
// reconciliation audit record applied (or the original on a
// request_id dedup hit).
func (c *Client) ResolveOperation(ctx context.Context, r runtime.Resolution) (store.ReconciliationRecord, error) {
	var rec store.ReconciliationRecord
	err := c.do(ctx, http.MethodPost,
		"/v1/tool-calls/"+r.CallID+"/resolutions",
		map[string]any{
			"action":            r.Action,
			"note":              r.Note,
			"risk_acknowledged": r.RiskAcknowledged,
			"request_id":        r.RequestID,
		}, &rec)
	return rec, err
}

// Reconciliations returns a call's resolution audit history.
func (c *Client) Reconciliations(ctx context.Context, callID string) ([]store.ReconciliationRecord, error) {
	var recs []store.ReconciliationRecord
	err := c.do(ctx, http.MethodGet,
		"/v1/tool-calls/"+callID+"/reconciliations", nil, &recs)
	return recs, err
}

// Watch streams run events over SSE, transparently reconnecting with the
// last seen seq in Last-Event-ID after a drop (up to 5 retries with
// backoff). The channel closes after run.finished or ctx cancellation.
func (c *Client) Watch(ctx context.Context, runID string, afterSeq int64) (<-chan schema.Event, error) {
	out := make(chan schema.Event, 64)
	go c.watchLoop(ctx, runID, afterSeq, false, out)
	return out, nil
}

// WatchTree is Watch plus the run's descendants' events (with Event.Path),
// like Engine.WatchTree (SSE ?children=1).
func (c *Client) WatchTree(ctx context.Context, runID string, afterSeq int64) (<-chan schema.Event, error) {
	out := make(chan schema.Event, 64)
	go c.watchLoop(ctx, runID, afterSeq, true, out)
	return out, nil
}

// Events is an alias of Watch matching the §4.4 naming.
func (c *Client) Events(ctx context.Context, runID string, afterSeq int64) (<-chan schema.Event, error) {
	return c.Watch(ctx, runID, afterSeq)
}

const maxReconnects = 5

func (c *Client) watchLoop(ctx context.Context, runID string, after int64, tree bool, out chan<- schema.Event) {
	defer close(out)
	backoff := 50 * time.Millisecond
	for attempt := 0; attempt <= maxReconnects; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff *= 2
		}
		last, done, err := c.streamOnce(ctx, runID, after, tree, out)
		if last > after {
			after = last
		}
		if done || err == nil {
			return
		}
		if ctx.Err() != nil {
			return
		}
	}
}

// streamOnce reads one SSE connection. It returns the last seq delivered,
// whether the stream ended normally (run.finished / server close after
// finish) and any transport error.
func (c *Client) streamOnce(ctx context.Context, runID string, after int64, tree bool, out chan<- schema.Event) (int64, bool, error) {
	url := c.base + "/v1/runs/" + runID + "/events"
	if tree {
		url += "?children=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return after, false, err
	}
	req.Header.Set("Accept", "text/event-stream")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if after > 0 {
		req.Header.Set("Last-Event-ID", strconv.FormatInt(after, 10))
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return after, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return after, false, decodeError(resp)
	}
	r := sse.NewReader(resp.Body)
	finished := false
	for {
		ev, err := r.Next()
		if err != nil {
			if errors.Is(err, io.EOF) && finished {
				return after, true, nil // tree stream: closed after the descendants drained
			}
			if errors.Is(err, io.EOF) {
				return after, false, io.ErrUnexpectedEOF // dropped mid-stream: reconnect
			}
			return after, false, err
		}
		if ev.Data == "" {
			continue
		}
		var se schema.Event
		if err := json.Unmarshal([]byte(ev.Data), &se); err != nil {
			continue
		}
		if se.Seq > after && len(se.Path) == 0 {
			after = se.Seq
		}
		select {
		case out <- se:
		case <-ctx.Done():
			return after, false, ctx.Err()
		}
		if se.Type == schema.EventRunFinished && len(se.Path) == 0 {
			if !tree {
				return after, true, nil
			}
			finished = true
		}
	}
}

// Memories lists long-term memory entries (kind "" = all).
func (c *Client) Memories(ctx context.Context, kind string) ([]memory.Entry, error) {
	var entries []memory.Entry
	err := c.do(ctx, http.MethodGet,
		"/v1/memories?kind="+kind, nil, &entries)
	return entries, err
}

// DeleteMemory removes a memory entry by id.
// ConsolidateMemory starts memory consolidation for agent ("" = the
// latest run's): one run per user with new sessions, none when nothing
// new finished.
func (c *Client) ConsolidateMemory(ctx context.Context, agentName string) ([]runtime.RunRef, error) {
	var out struct {
		Runs []runtime.RunRef `json:"runs"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/memories/consolidate", map[string]string{"agent": agentName}, &out)
	return out.Runs, err
}

// AddMemory adds an entry (e.g. kind org).
func (c *Client) AddMemory(ctx context.Context, kind, content string) (memory.Entry, error) {
	var en memory.Entry
	err := c.do(ctx, http.MethodPost, "/v1/memories", map[string]string{"kind": kind, "content": content}, &en)
	return en, err
}

func (c *Client) DeleteMemory(ctx context.Context, entryID string) error {
	return c.do(ctx, http.MethodDelete, "/v1/memories/"+entryID, nil, nil)
}

// Device is a registered remote execution environment.
type Device struct {
	ID           string     `json:"id"`
	Name         string     `json:"name"`
	Online       bool       `json:"online"`
	LastSeen     *time.Time `json:"last_seen,omitempty"`
	Generation   int64      `json:"generation"`
	CreatedAt    time.Time  `json:"created_at"`
	Capabilities struct {
		OS        string `json:"os"`
		Hostname  string `json:"hostname"`
		Workspace string `json:"workspace"`
		Sandbox   string `json:"sandbox"`
	} `json:"capabilities"`
}

// CreateDevice registers a device and returns its id and token (the
// token is only returned once).
func (c *Client) CreateDevice(ctx context.Context, name string) (id, token string, err error) {
	var out struct {
		DeviceID    string `json:"device_id"`
		DeviceToken string `json:"device_token"`
	}
	err = c.do(ctx, http.MethodPost, "/v1/devices", map[string]string{"name": name}, &out)
	return out.DeviceID, out.DeviceToken, err
}

// ListDevices returns the caller's devices.
func (c *Client) ListDevices(ctx context.Context) ([]Device, error) {
	var out struct {
		Devices []Device `json:"devices"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/devices", nil, &out)
	return out.Devices, err
}

// DeleteDevice revokes a device.
func (c *Client) DeleteDevice(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/devices/"+id, nil, nil)
}

// TriggerSpec describes a trigger to create.
type TriggerSpec struct {
	Name    string `json:"name"`
	Kind    string `json:"kind"` // schedule | webhook
	Cron    string `json:"cron,omitempty"`
	TZ      string `json:"tz,omitempty"`
	Agent   string `json:"agent"`
	Prompt  string `json:"prompt"`
	Overlap string `json:"overlap,omitempty"`
}

// Trigger is a server trigger.
type Trigger struct {
	TriggerSpec
	ID        string     `json:"id"`
	LastRunID string     `json:"last_run_id,omitempty"`
	Skipped   int        `json:"skipped,omitempty"`
	LastError string     `json:"last_error,omitempty"`
	NextFire  *time.Time `json:"next_fire,omitempty"`
}

// CreateTrigger creates a schedule or webhook. For webhooks it returns the
// hook path and token (shown once).
func (c *Client) CreateTrigger(ctx context.Context, spec TriggerSpec) (t Trigger, hookURL, hookToken string, err error) {
	var out struct {
		Trigger   Trigger `json:"trigger"`
		HookURL   string  `json:"hook_url"`
		HookToken string  `json:"hook_token"`
	}
	err = c.do(ctx, http.MethodPost, "/v1/triggers", spec, &out)
	return out.Trigger, out.HookURL, out.HookToken, err
}

// ListTriggers returns the caller's triggers.
func (c *Client) ListTriggers(ctx context.Context) ([]Trigger, error) {
	var out struct {
		Triggers []Trigger `json:"triggers"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/triggers", nil, &out)
	return out.Triggers, err
}

// DeleteTrigger removes a trigger.
func (c *Client) DeleteTrigger(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/triggers/"+id, nil, nil)
}
