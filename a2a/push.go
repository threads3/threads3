package a2a

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/netguard"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Push notifications (spec §3.1.7–3.1.10, §4.3): a client registers a
// webhook for a task; the agent POSTs a StreamResponse statusUpdate to it
// on every state change until the task ends. The payload carries the
// state only — clients fetch the result with GetTask (so an output filter
// in front of the A2A endpoint also applies to it).

// PusherConfig configures a Pusher.
type PusherConfig struct {
	Engine *runtime.Engine
	// Path persists the configurations (JSON, 0600; credentials are
	// secrets). "" keeps them in memory. Load/Save, when set, replace the
	// file (e.g. a shared document store).
	Path string
	Load func() ([]byte, error)
	Save func([]byte) error
	// Client delivers; nil = a guarded client that refuses private and
	// loopback addresses (SSRF, spec §13.2), 15 s timeout, no redirects
	// to other hosts.
	Client *http.Client
	// MaxPerTask bounds the configurations of one task (default 10).
	MaxPerTask int
	Log        *slog.Logger
}

type storedPush struct {
	Scope string `json:"scope"`
	TaskPushNotificationConfig
}

// Pusher stores push configurations and delivers notifications. One
// Pusher serves every A2A Server of a host (Config.Push).
type Pusher struct {
	cfg      PusherConfig
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	mu       sync.Mutex
	items    []storedPush
	watching map[string]bool // scope \x00 task
}

// NewPusher loads the stored configurations; Start resumes delivery.
func NewPusher(cfg PusherConfig) (*Pusher, error) {
	if cfg.MaxPerTask <= 0 {
		cfg.MaxPerTask = 10
	}
	if cfg.Client == nil {
		cfg.Client = netguard.Client(netguard.Options{Timeout: 15 * time.Second, SameOrigin: true})
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pusher{cfg: cfg, ctx: ctx, cancel: cancel, watching: map[string]bool{}}
	var b []byte
	var err error
	switch {
	case cfg.Load != nil:
		b, err = cfg.Load()
	case cfg.Path != "":
		if b, err = os.ReadFile(cfg.Path); os.IsNotExist(err) {
			err = nil
		}
	}
	if err != nil {
		cancel()
		return nil, err
	}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &p.items); err != nil {
			cancel()
			return nil, err
		}
	}
	return p, nil
}

// Start resumes delivery for every task with a stored configuration.
func (p *Pusher) Start() {
	p.mu.Lock()
	seen := map[string]bool{}
	var tasks [][2]string
	for _, it := range p.items {
		if k := it.Scope + "\x00" + it.TaskID; !seen[k] {
			seen[k] = true
			tasks = append(tasks, [2]string{it.Scope, it.TaskID})
		}
	}
	p.mu.Unlock()
	for _, t := range tasks {
		p.watch(t[0], t[1])
	}
}

// Close stops delivery.
func (p *Pusher) Close() {
	p.cancel()
	p.wg.Wait()
}

func (p *Pusher) saveLocked() {
	b, _ := json.MarshalIndent(p.items, "", "  ")
	var err error
	switch {
	case p.cfg.Save != nil:
		err = p.cfg.Save(b)
	case p.cfg.Path != "":
		if err = os.MkdirAll(filepath.Dir(p.cfg.Path), 0o700); err == nil {
			tmp := p.cfg.Path + ".tmp"
			if err = os.WriteFile(tmp, b, 0o600); err == nil {
				err = os.Rename(tmp, p.cfg.Path)
			}
		}
	}
	if err != nil {
		p.cfg.Log.Error("a2a push: save", "err", err)
	}
}

func validWebhook(raw string) *RPCError {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil || len(raw) > 2048 {
		return rpcErr(CodeInvalidParams, "Invalid parameters: url must be an absolute http(s) URL")
	}
	return nil
}

// masked hides the credentials (secrets) in configurations returned to clients.
func masked(c TaskPushNotificationConfig) TaskPushNotificationConfig {
	if c.Authentication != nil {
		a := *c.Authentication
		if a.Credentials != "" {
			a.Credentials = "***"
		}
		c.Authentication = &a
	}
	return c
}

func (p *Pusher) create(scope string, c TaskPushNotificationConfig) (TaskPushNotificationConfig, *RPCError) {
	if e := validWebhook(c.URL); e != nil {
		return c, e
	}
	if a := c.Authentication; a != nil && (a.Scheme == "" || strings.ContainsAny(a.Scheme+a.Credentials, "\r\n")) {
		return c, rpcErr(CodeInvalidParams, "Invalid parameters: authentication.scheme required")
	}
	if strings.ContainsAny(c.Token, "\r\n") {
		return c, rpcErr(CodeInvalidParams, "Invalid parameters: bad token")
	}
	if c.ID == "" {
		b := make([]byte, 8)
		rand.Read(b)
		c.ID = "push_" + hex.EncodeToString(b)
	}
	p.mu.Lock()
	n := 0
	replaced := false
	for i, it := range p.items {
		if it.Scope == scope && it.TaskID == c.TaskID {
			if it.ID == c.ID {
				p.items[i].TaskPushNotificationConfig, replaced = c, true
			}
			n++
		}
	}
	if !replaced {
		if n >= p.cfg.MaxPerTask {
			p.mu.Unlock()
			return c, rpcErr(CodeInvalidParams, "Invalid parameters: at most %d push configurations per task", p.cfg.MaxPerTask)
		}
		p.items = append(p.items, storedPush{Scope: scope, TaskPushNotificationConfig: c})
	}
	p.saveLocked()
	p.mu.Unlock()
	p.watch(scope, c.TaskID)
	return masked(c), nil
}

func (p *Pusher) list(scope, taskID string) []TaskPushNotificationConfig {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := []TaskPushNotificationConfig{}
	for _, it := range p.items {
		if it.Scope == scope && it.TaskID == taskID {
			out = append(out, masked(it.TaskPushNotificationConfig))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (p *Pusher) remove(scope, taskID, id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.items[:0]
	for _, it := range p.items {
		if it.Scope == scope && it.TaskID == taskID && (id == "" || it.ID == id) {
			continue
		}
		out = append(out, it)
	}
	p.items = out
	p.saveLocked()
}

func (p *Pusher) targets(scope, taskID string) []TaskPushNotificationConfig {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []TaskPushNotificationConfig
	for _, it := range p.items {
		if it.Scope == scope && it.TaskID == taskID {
			out = append(out, it.TaskPushNotificationConfig)
		}
	}
	return out
}

// watch follows a task (once per task) and notifies its webhooks on every
// state change; at a terminal state its configurations are dropped.
func (p *Pusher) watch(scope, taskID string) {
	k := scope + "\x00" + taskID
	p.mu.Lock()
	if p.watching[k] || p.ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	p.watching[k] = true
	p.wg.Add(1)
	p.mu.Unlock()
	go func() {
		defer p.wg.Done()
		defer func() { p.mu.Lock(); delete(p.watching, k); p.mu.Unlock() }()
		ctx := runtime.WithScope(p.ctx, scope)
		eng := p.cfg.Engine
		v, err := eng.Get(ctx, taskID)
		if err != nil {
			p.remove(scope, taskID, "") // the task is gone
			return
		}
		last := ""
		notify := func(v runtime.RunView) bool {
			state := stateOf(v.Record.Status)
			if state != last {
				last = state
				ev := StreamResponse{StatusUpdate: &TaskStatusUpdateEvent{TaskID: v.Record.ID, ContextID: v.Record.TaskID,
					Status: TaskStatus{State: state, Timestamp: v.Record.UpdatedAt.UTC().Format(time.RFC3339)}}}
				for _, c := range p.targets(scope, taskID) {
					p.deliver(c, ev)
				}
			}
			if store.TerminalRun(v.Record.Status) {
				p.remove(scope, taskID, "")
				return true
			}
			return false
		}
		if notify(v) {
			return
		}
		ch, err := eng.Watch(ctx, taskID, 0)
		if err != nil {
			return
		}
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-ch:
				if !ok {
					return
				}
				if ev.Type != schema.EventRunStateChanged && ev.Type != schema.EventRunFinished {
					continue
				}
				if v, err := eng.Get(ctx, taskID); err == nil && notify(v) {
					return
				}
			}
		}
	}()
}

// deliver POSTs one notification: up to 3 attempts with backoff; 2xx acknowledges.
func (p *Pusher) deliver(c TaskPushNotificationConfig, ev StreamResponse) {
	body, _ := json.Marshal(ev)
	for attempt, wait := 0, time.Second; attempt < 3; attempt, wait = attempt+1, wait*2 {
		if attempt > 0 {
			select {
			case <-p.ctx.Done():
				return
			case <-time.After(wait):
			}
		}
		req, err := http.NewRequestWithContext(p.ctx, http.MethodPost, c.URL, bytes.NewReader(body))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/a2a+json")
		if a := c.Authentication; a != nil {
			req.Header.Set("Authorization", strings.TrimSpace(a.Scheme+" "+a.Credentials))
		}
		if c.Token != "" {
			req.Header.Set("X-A2A-Notification-Token", c.Token)
		}
		resp, err := p.cfg.Client.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode/100 == 2 {
				return
			}
		}
		if p.ctx.Err() != nil {
			return
		}
	}
	p.cfg.Log.Warn("a2a push: delivery failed", "task", c.TaskID, "config", c.ID)
}
