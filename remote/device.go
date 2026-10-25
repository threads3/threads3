package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Device is the executing side: it connects to a threads3 server,
// long-polls for operations and runs them with local tools in its own
// workspace and sandbox.
type Device struct {
	Server    string // base URL, e.g. https://host:7433
	Token     string // device token
	Workspace string
	// StateDir holds the operation journal (default <Workspace>/.threads3-device).
	StateDir      string
	Sandbox       sandbox.Mode
	WritableRoots []string
	Tools         []tool.Tool
	HTTP          *http.Client
	Logf          func(format string, args ...any)

	mu      sync.Mutex
	running map[string]context.CancelFunc // op id -> cancel (this process)
	gen     int64
}

// journal entry states.
const (
	jRunning = "running"
	jDone    = "done"
	jUnknown = "unknown"
)

type journalEntry struct {
	OpID   string  `json:"op_id"`
	State  string  `json:"state"`
	Report *Report `json:"report,omitempty"`
	Acked  bool    `json:"acked"`
}

var opIDRe = regexp.MustCompile(`^[A-Za-z0-9_.:/-]{1,200}$`)

func (d *Device) logf(f string, a ...any) {
	if d.Logf != nil {
		d.Logf(f, a...)
	}
}

func (d *Device) stateDir() string {
	if d.StateDir != "" {
		return d.StateDir
	}
	return filepath.Join(d.Workspace, ".threads3-device")
}

func (d *Device) entryPath(op string) string {
	return filepath.Join(d.stateDir(), "ops", strings.NewReplacer("/", "_", ":", "_").Replace(op)+".json")
}

func (d *Device) readEntry(op string) (journalEntry, bool) {
	b, err := os.ReadFile(d.entryPath(op))
	if err != nil {
		return journalEntry{}, false
	}
	var e journalEntry
	if json.Unmarshal(b, &e) != nil {
		return journalEntry{}, false
	}
	return e, true
}

// writeEntry persists an entry durably (write, fsync, rename).
func (d *Device) writeEntry(e journalEntry) error {
	p := d.entryPath(e.OpID)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	b, _ := json.Marshal(e)
	f, err := os.CreateTemp(filepath.Dir(p), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	return os.Rename(f.Name(), p)
}

// recoverJournal marks operations left running by a previous process as
// unknown (the process died mid-execution) and returns entries whose
// reports were never acknowledged.
func (d *Device) recoverJournal() []journalEntry {
	paths, _ := filepath.Glob(filepath.Join(d.stateDir(), "ops", "*.json"))
	var pending []journalEntry
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var e journalEntry
		if json.Unmarshal(b, &e) != nil {
			continue
		}
		if e.State == jRunning {
			e.State = jUnknown
			e.Report = &Report{OpID: e.OpID, Status: StatusUnknown}
			e.Acked = false
			d.writeEntry(e)
		}
		if !e.Acked && e.Report != nil {
			pending = append(pending, e)
		}
	}
	return pending
}

func (d *Device) post(ctx context.Context, path string, body, out any) (int, error) {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(d.Server, "/")+path, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+d.Token)
	hc := d.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 60 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return resp.StatusCode, fmt.Errorf("%s: HTTP %d: %s", path, resp.StatusCode, msg)
	}
	if out != nil {
		return 200, json.NewDecoder(resp.Body).Decode(out)
	}
	return 200, nil
}

// Run connects and serves operations until ctx ends. A revoked device
// (401) stops with an error; other failures reconnect with backoff.
func (d *Device) Run(ctx context.Context) error {
	if d.running == nil {
		d.running = map[string]context.CancelFunc{}
	}
	for _, e := range d.recoverJournal() {
		go d.deliver(ctx, e)
	}
	tools := map[string]tool.Tool{}
	var names []string
	for _, t := range d.Tools {
		tools[t.Spec().Name] = t
		names = append(names, t.Spec().Name)
	}
	host, _ := os.Hostname()
	caps := Capabilities{OS: runtime.GOOS, Arch: runtime.GOARCH, Hostname: host,
		Workspace: d.Workspace, Sandbox: string(d.Sandbox), Tools: names}
	backoff := time.Second
	for ctx.Err() == nil {
		var conn struct {
			Generation int64 `json:"generation"`
		}
		status, err := d.post(ctx, "/v1/device/connect", caps, &conn)
		if status == http.StatusUnauthorized {
			return fmt.Errorf("device token rejected (revoked?): %w", err)
		}
		if err != nil {
			d.logf("connect failed: %v (retry in %s)", err, backoff)
			sleepCtx(ctx, backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		d.mu.Lock()
		d.gen = conn.Generation
		d.mu.Unlock()
		d.logf("connected, generation %d", conn.Generation)
		for ctx.Err() == nil {
			var res struct {
				Operations []Operation `json:"operations"`
			}
			status, err := d.post(ctx, "/v1/device/poll", map[string]int64{"generation": conn.Generation}, &res)
			if status == http.StatusUnauthorized {
				return fmt.Errorf("device token rejected (revoked?): %w", err)
			}
			if err != nil {
				d.logf("poll: %v; reconnecting", err)
				sleepCtx(ctx, time.Second)
				break
			}
			for _, op := range res.Operations {
				d.handle(ctx, tools, op)
			}
		}
	}
	return ctx.Err()
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func (d *Device) handle(ctx context.Context, tools map[string]tool.Tool, op Operation) {
	if !opIDRe.MatchString(op.ID) {
		d.logf("rejecting operation with invalid id %q", op.ID)
		return
	}
	if op.Kind == KindCancel {
		d.mu.Lock()
		if cancel, ok := d.running[op.ID]; ok {
			cancel()
		}
		d.mu.Unlock()
		return
	}
	d.mu.Lock()
	_, inProcess := d.running[op.ID]
	d.mu.Unlock()
	if inProcess {
		return // redelivery while executing: the report will follow
	}
	if e, ok := d.readEntry(op.ID); ok {
		if e.Report != nil {
			go d.deliver(ctx, e) // done or unknown: re-report, never re-execute
		}
		return
	}
	// Write-ahead: the journal records the attempt before any effect.
	if err := d.writeEntry(journalEntry{OpID: op.ID, State: jRunning}); err != nil {
		d.logf("journal write failed for %s: %v (operation not executed)", op.ID, err)
		return
	}
	octx, cancel := context.WithCancel(ctx)
	if op.TimeoutMS > 0 {
		octx, cancel = context.WithTimeout(ctx, time.Duration(op.TimeoutMS)*time.Millisecond)
	}
	d.mu.Lock()
	d.running[op.ID] = cancel
	d.mu.Unlock()
	go func() {
		rep := d.execute(octx, tools, op)
		cancel()
		e := journalEntry{OpID: op.ID, State: jDone, Report: &rep}
		if err := d.writeEntry(e); err != nil {
			d.logf("journal write failed for %s: %v", op.ID, err)
		}
		// Leave "in process" as soon as the result is journaled: a
		// redelivery from here on re-reports from the journal instead of
		// being skipped while this goroutine is still acknowledging.
		d.mu.Lock()
		delete(d.running, op.ID)
		d.mu.Unlock()
		d.deliver(ctx, e)
	}()
}

func (d *Device) execute(ctx context.Context, tools map[string]tool.Tool, op Operation) Report {
	rep := Report{OpID: op.ID, Status: StatusFailed}
	t, ok := tools[op.Tool]
	if !ok {
		r := tool.TextResult("capability_missing: tool "+op.Tool+" is not available on this device", true)
		rep.Result = &r
		return rep
	}
	if err := tool.Validate(t.Spec(), op.Input); err != nil {
		r := tool.TextResult("invalid input: "+err.Error(), true)
		rep.Result = &r
		return rep
	}
	c := tool.Call{CallID: op.ID, IdempotencyKey: op.ID, Input: op.Input, Workdir: d.Workspace,
		HiddenPaths: []string{d.stateDir()}}
	if d.Sandbox != "" && d.Sandbox != sandbox.ModeNone {
		c.Sandbox = &sandbox.Spec{Mode: d.Sandbox, Workspace: d.Workspace,
			WritableRoots: d.WritableRoots, DenyWrite: []string{d.stateDir()}, DenyRead: []string{d.stateDir()}}
	}
	var r tool.Result
	var err error
	func() {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("tool panicked: %v", p)
			}
		}()
		r, err = t.Execute(ctx, c)
	}()
	if err != nil {
		r = tool.TextResult(err.Error(), true)
		if schema.CodeOf(err) == schema.CodeCancelled || ctx.Err() != nil {
			r = tool.TextResult("cancelled on device: "+err.Error(), true)
		}
	}
	rep.Result = &r
	if !r.IsError {
		rep.Status = StatusSucceeded
	}
	return rep
}

// deliver posts a report until acknowledged, then marks it acked.
func (d *Device) deliver(ctx context.Context, e journalEntry) {
	backoff := 500 * time.Millisecond
	for ctx.Err() == nil {
		d.mu.Lock()
		e.Report.Generation = d.gen
		d.mu.Unlock()
		status, err := d.post(ctx, "/v1/device/result", e.Report, nil)
		if err == nil {
			e.Acked = true
			d.writeEntry(e)
			return
		}
		if status == http.StatusUnauthorized {
			return
		}
		d.logf("report %s: %v (retry in %s)", e.OpID, err, backoff)
		sleepCtx(ctx, backoff)
		backoff = min(backoff*2, 15*time.Second)
	}
}
