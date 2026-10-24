// Package remote executes tool calls on user devices (design 11): the
// server-side Hub queues operations per device and implements
// runtime.RemoteExecutor; a device process (Device) connects outbound,
// long-polls for operations, executes them in its own workspace and
// sandbox, and reports results. Exactly-once execution per operation
// id rests on the device's write-ahead journal.
package remote

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// Operation kinds.
const (
	KindExec   = "exec"
	KindCancel = "cancel"
)

// Operation statuses reported by devices.
const (
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusUnknown   = "unknown"
)

// Operation is one unit of work sent to a device.
type Operation struct {
	ID        string          `json:"op_id"`
	Kind      string          `json:"kind"`
	Tool      string          `json:"tool,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	TimeoutMS int64           `json:"timeout_ms,omitempty"`
}

// Report is a device's result for one operation.
type Report struct {
	Generation int64        `json:"generation"`
	OpID       string       `json:"op_id"`
	Status     string       `json:"status"`
	Result     *tool.Result `json:"result,omitempty"`
}

// Capabilities is what a device advertises on connect.
type Capabilities struct {
	OS        string   `json:"os"`
	Arch      string   `json:"arch"`
	Hostname  string   `json:"hostname"`
	Workspace string   `json:"workspace"`
	Sandbox   string   `json:"sandbox"`
	Tools     []string `json:"tools"`
}

// DeviceRecord is a registered device (token stored hashed).
type DeviceRecord struct {
	ID        string       `json:"id"`
	Scope     string       `json:"scope"`
	Name      string       `json:"name"`
	TokenHash string       `json:"token_hash"`
	CreatedAt time.Time    `json:"created_at"`
	Caps      Capabilities `json:"capabilities"`
}

// Registry is the durable device registry, persisted as JSON with
// atomic writes. Tokens are only ever stored as sha256 hashes.
type Registry struct {
	path string
	mu   sync.Mutex
	devs map[string]DeviceRecord
}

// OpenRegistry loads (or creates) the registry at path.
func OpenRegistry(path string) (*Registry, error) {
	r := &Registry{path: path, devs: map[string]DeviceRecord{}}
	b, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if len(b) > 0 {
		var list []DeviceRecord
		if err := json.Unmarshal(b, &list); err != nil {
			return nil, fmt.Errorf("devices registry: %w", err)
		}
		for _, d := range list {
			r.devs[d.ID] = d
		}
	}
	return r, nil
}

func (r *Registry) saveLocked() error {
	list := make([]DeviceRecord, 0, len(r.devs))
	for _, d := range r.devs {
		list = append(list, d)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	b, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(r.path), 0o700); err != nil {
		return err
	}
	tmp := r.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, r.path)
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func hashToken(tok string) string {
	s := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(s[:])
}

// Create registers a device in scope and returns it with its token
// (shown once; only the hash is kept).
func (r *Registry) Create(scope, name string, now time.Time) (DeviceRecord, string, error) {
	if name == "" {
		return DeviceRecord{}, "", schema.Errorf(schema.CodeInvalidInput, "device name required")
	}
	tok := "t3d_" + randHex(24)
	d := DeviceRecord{ID: "dev_" + randHex(8), Scope: scope, Name: name,
		TokenHash: hashToken(tok), CreatedAt: now.UTC()}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.devs[d.ID] = d
	if err := r.saveLocked(); err != nil {
		delete(r.devs, d.ID)
		return DeviceRecord{}, "", err
	}
	return d, tok, nil
}

// Authenticate resolves a device token.
func (r *Registry) Authenticate(tok string) (DeviceRecord, bool) {
	h := hashToken(tok)
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, d := range r.devs {
		if d.TokenHash == h {
			return d, true
		}
	}
	return DeviceRecord{}, false
}

// Get returns a device in scope.
func (r *Registry) Get(scope, id string) (DeviceRecord, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.devs[id]
	if !ok || d.Scope != scope {
		return DeviceRecord{}, false
	}
	return d, true
}

// List returns the scope's devices.
func (r *Registry) List(scope string) []DeviceRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []DeviceRecord
	for _, d := range r.devs {
		if d.Scope == scope {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Delete revokes a device.
func (r *Registry) Delete(scope, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.devs[id]
	if !ok || d.Scope != scope {
		return schema.Errorf(schema.CodeNotFound, "device %s not found", id)
	}
	delete(r.devs, id)
	return r.saveLocked()
}

// setCaps records the capabilities a device advertised.
func (r *Registry) setCaps(id string, c Capabilities) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if d, ok := r.devs[id]; ok {
		d.Caps = c
		r.devs[id] = d
		_ = r.saveLocked()
	}
}
