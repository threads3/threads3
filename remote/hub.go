package remote

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// DefaultRemoteTools are the tools a device can execute.
var DefaultRemoteTools = []string{"read_file", "write_file", "edit_file",
	"list_dir", "glob", "grep", "bash", "todo_write"}

// Hub is the server side of the device channel. It implements
// runtime.RemoteExecutor.
type Hub struct {
	Registry *Registry
	// OfflineAfter is how long a device may go without polling before
	// queued operations fail with device_unavailable (default 45s).
	OfflineAfter time.Duration
	// PollWait bounds one long-poll (default 25s).
	PollWait time.Duration
	tools    map[string]bool
	now      func() time.Time

	mu   sync.Mutex
	devs map[string]*devState
}

type devState struct {
	generation int64
	queue      []Operation          // not yet delivered in this generation
	inflight   map[string]Operation // delivered, awaiting a report
	waiters    map[string]chan Report
	lastSeen   time.Time
	polling    int
	notify     chan struct{}
}

// NewHub returns a Hub over reg handling DefaultRemoteTools.
func NewHub(reg *Registry) *Hub {
	h := &Hub{Registry: reg, OfflineAfter: 45 * time.Second, PollWait: 25 * time.Second,
		tools: map[string]bool{}, now: time.Now, devs: map[string]*devState{}}
	for _, t := range DefaultRemoteTools {
		h.tools[t] = true
	}
	return h
}

// Handles implements runtime.RemoteExecutor.
func (h *Hub) Handles(name string) bool { return h.tools[name] }

func (h *Hub) state(id string) *devState {
	d := h.devs[id]
	if d == nil {
		d = &devState{inflight: map[string]Operation{}, waiters: map[string]chan Report{},
			notify: make(chan struct{}, 1)}
		h.devs[id] = d
	}
	return d
}

func (d *devState) wake() {
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

// online reports whether the device polled recently. Callers hold h.mu.
func (h *Hub) onlineLocked(d *devState) bool {
	return d.polling > 0 || (!d.lastSeen.IsZero() && h.now().Sub(d.lastSeen) < h.OfflineAfter)
}

// Online reports a device's connectivity.
func (h *Hub) Online(id string) (online bool, lastSeen time.Time, generation int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	d := h.state(id)
	return h.onlineLocked(d), d.lastSeen, d.generation
}

// Execute implements runtime.RemoteExecutor: queue the call as an
// operation for the device and wait for its report.
func (h *Hub) Execute(ctx context.Context, scope, env string, spec tool.Spec, c tool.Call) (tool.Result, error) {
	dev, ok := h.Registry.Get(scope, env)
	if !ok {
		return tool.TextResult(fmt.Sprintf("device_unavailable: environment %q is not a registered device", env), true), nil
	}
	op := Operation{ID: c.IdempotencyKey, Kind: KindExec, Tool: spec.Name, Input: c.Input}
	if op.ID == "" {
		op.ID = c.CallID
	}
	if dl, ok := ctx.Deadline(); ok {
		op.TimeoutMS = time.Until(dl).Milliseconds()
	}
	ch := make(chan Report, 1)
	h.mu.Lock()
	d := h.state(dev.ID)
	d.waiters[op.ID] = ch
	_, queued := findOp(d.queue, op.ID)
	if _, inflight := d.inflight[op.ID]; !queued && !inflight {
		d.queue = append(d.queue, op)
		d.wake()
	}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		if d.waiters[op.ID] == ch {
			delete(d.waiters, op.ID)
		}
		h.mu.Unlock()
	}()

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case rep := <-ch:
			return reportResult(dev.Name, rep), nil
		case <-ctx.Done():
			h.mu.Lock()
			if i, ok := findOp(d.queue, op.ID); ok {
				d.queue = append(d.queue[:i], d.queue[i+1:]...) // never delivered
			} else {
				delete(d.inflight, op.ID)
				d.queue = append(d.queue, Operation{ID: op.ID, Kind: KindCancel})
				d.wake()
			}
			h.mu.Unlock()
			return tool.Result{}, ctx.Err()
		case <-tick.C:
			h.mu.Lock()
			i, stillQueued := findOp(d.queue, op.ID)
			offline := !h.onlineLocked(d)
			if stillQueued && offline {
				d.queue = append(d.queue[:i], d.queue[i+1:]...)
				h.mu.Unlock()
				return tool.TextResult(fmt.Sprintf("device_unavailable: device %q (%s) is offline; the operation was not delivered", dev.Name, dev.ID), true), nil
			}
			h.mu.Unlock()
		}
	}
}

func findOp(ops []Operation, id string) (int, bool) {
	for i, o := range ops {
		if o.ID == id && o.Kind == KindExec {
			return i, true
		}
	}
	return 0, false
}

func reportResult(name string, rep Report) tool.Result {
	switch rep.Status {
	case StatusUnknown:
		return tool.TextResult(fmt.Sprintf("effect unknown: device %q restarted while executing this operation; it may or may not have taken effect — verify the current state before retrying", name), true)
	case StatusSucceeded, StatusFailed:
		if rep.Result != nil {
			return *rep.Result
		}
		return tool.TextResult("device reported "+rep.Status+" without a result", rep.Status == StatusFailed)
	}
	return tool.TextResult("device reported invalid status "+rep.Status, true)
}

// Connect starts a new session generation for a device: operations
// delivered under older generations are queued for redelivery (the
// device journal deduplicates them).
func (h *Hub) Connect(dev DeviceRecord, caps Capabilities) int64 {
	h.Registry.setCaps(dev.ID, caps)
	h.mu.Lock()
	defer h.mu.Unlock()
	d := h.state(dev.ID)
	d.generation++
	var redo []Operation
	for _, op := range d.inflight {
		redo = append(redo, op)
	}
	d.inflight = map[string]Operation{}
	d.queue = append(redo, d.queue...)
	d.lastSeen = h.now()
	d.wake()
	return d.generation
}

// errStaleGeneration is returned to polls from a superseded session.
var errStaleGeneration = schema.Errorf(schema.CodeStateConflict, "stale device session generation; reconnect")

// Poll long-polls for operations in the current generation.
func (h *Hub) Poll(ctx context.Context, dev DeviceRecord, gen int64) ([]Operation, error) {
	h.mu.Lock()
	d := h.state(dev.ID)
	if gen != d.generation {
		h.mu.Unlock()
		return nil, errStaleGeneration
	}
	d.polling++
	d.lastSeen = h.now()
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		d.polling--
		d.lastSeen = h.now()
		h.mu.Unlock()
	}()
	timer := time.NewTimer(h.PollWait)
	defer timer.Stop()
	for {
		h.mu.Lock()
		if gen != d.generation {
			h.mu.Unlock()
			return nil, errStaleGeneration
		}
		if len(d.queue) > 0 {
			ops := d.queue
			d.queue = nil
			for _, op := range ops {
				if op.Kind == KindExec {
					d.inflight[op.ID] = op
				}
			}
			h.mu.Unlock()
			return ops, nil
		}
		h.mu.Unlock()
		select {
		case <-d.notify:
		case <-timer.C:
			return nil, nil
		case <-ctx.Done():
			return nil, nil
		}
	}
}

// Report records a device result (idempotent by op id; reports for
// unknown or finished operations are acknowledged and dropped).
func (h *Hub) Report(dev DeviceRecord, rep Report) {
	h.mu.Lock()
	defer h.mu.Unlock()
	d := h.state(dev.ID)
	d.lastSeen = h.now()
	delete(d.inflight, rep.OpID)
	if ch, ok := d.waiters[rep.OpID]; ok {
		select {
		case ch <- rep:
		default:
		}
	}
}

// --- device-facing HTTP ------------------------------------------------------

// DeviceHandler serves /v1/device/{connect,poll,result} authenticated by
// device tokens only.
func (h *Hub) DeviceHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/device/connect", h.withDevice(func(w http.ResponseWriter, r *http.Request, dev DeviceRecord) {
		var caps Capabilities
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&caps); err != nil {
			httpErr(w, schema.Errorf(schema.CodeInvalidInput, "bad body: %v", err))
			return
		}
		writeJSON(w, 200, map[string]any{"device_id": dev.ID, "generation": h.Connect(dev, caps)})
	}))
	mux.HandleFunc("POST /v1/device/poll", h.withDevice(func(w http.ResponseWriter, r *http.Request, dev DeviceRecord) {
		var body struct {
			Generation int64 `json:"generation"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&body); err != nil {
			httpErr(w, schema.Errorf(schema.CodeInvalidInput, "bad body: %v", err))
			return
		}
		ops, err := h.Poll(r.Context(), dev, body.Generation)
		if err != nil {
			httpErr(w, err)
			return
		}
		if ops == nil {
			ops = []Operation{}
		}
		writeJSON(w, 200, map[string]any{"operations": ops})
	}))
	mux.HandleFunc("POST /v1/device/result", h.withDevice(func(w http.ResponseWriter, r *http.Request, dev DeviceRecord) {
		var rep Report
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20)).Decode(&rep); err != nil || rep.OpID == "" {
			httpErr(w, schema.Errorf(schema.CodeInvalidInput, "bad report"))
			return
		}
		h.Report(dev, rep)
		writeJSON(w, 200, map[string]any{"ok": true})
	}))
	return mux
}

func (h *Hub) withDevice(fn func(http.ResponseWriter, *http.Request, DeviceRecord)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		dev, ok := h.Registry.Authenticate(tok)
		if tok == "" || !ok {
			httpErr(w, schema.Errorf(schema.CodeUnauthorized, "invalid device token"))
			return
		}
		fn(w, r, dev)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func httpErr(w http.ResponseWriter, err error) {
	code := schema.CodeOf(err)
	status := http.StatusInternalServerError
	switch code {
	case schema.CodeUnauthorized:
		status = http.StatusUnauthorized
	case schema.CodeInvalidInput:
		status = http.StatusBadRequest
	case schema.CodeStateConflict:
		status = http.StatusConflict
	case schema.CodeNotFound:
		status = http.StatusNotFound
	}
	msg := err.Error()
	if se, ok := err.(*schema.Error); ok {
		msg = se.Message
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{"code": code, "message": msg}})
}
