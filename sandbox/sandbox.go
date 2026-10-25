// Package sandbox confines exec-class tool calls: Seatbelt
// (sandbox-exec) on macOS, bubblewrap (bwrap) on Linux, unavailable
// elsewhere. When a sandbox is requested but unavailable the runtime
// reports capability_missing — it never falls back to trusted-local
// execution.
package sandbox

import (
	"context"
	"os/exec"
	"runtime"

	"github.com/threads3/framework/schema"
)

// Mode selects the sandbox posture of a Definition.
type Mode string

const (
	// ModeNone disables sandboxing (trusted-local execution).
	ModeNone Mode = "none"
	// ModeReadOnly denies all file writes except scratch devices.
	ModeReadOnly Mode = "read-only"
	// ModeWorkspaceWrite allows writes under the workspace plus
	// WritableRoots and scratch locations (tmp, /dev).
	ModeWorkspaceWrite Mode = "workspace-write"
)

// Stricter returns the more restrictive of two sandbox modes:
// read-only > workspace-write > none ("" counts as none).
func Stricter(a, b Mode) Mode {
	rank := func(m Mode) int {
		switch m {
		case ModeReadOnly:
			return 2
		case ModeWorkspaceWrite:
			return 1
		default: // ModeNone, "", unknown
			return 0
		}
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}

// Spec describes one sandboxed invocation, filled by the runtime from
// the Definition and engine configuration.
type Spec struct {
	Mode      Mode   `json:"mode"`
	Workspace string `json:"workspace,omitempty"`
	// WritableRoots are extra paths granted write access (e.g. Go
	// caches) in workspace-write mode.
	WritableRoots []string `json:"writable_roots,omitempty"`
	// DenyWrite paths are denied even when nested inside an allowed
	// root (e.g. the state directory inside the workspace).
	DenyWrite []string `json:"deny_write,omitempty"`
	// DenyRead paths cannot be read at all (the state directory, which holds
	// the server token); AllowRead are exceptions inside them.
	DenyRead  []string `json:"deny_read,omitempty"`
	AllowRead []string `json:"allow_read,omitempty"`
	// RestrictReads switches reads to an allowlist: only the system paths a
	// process needs, ReadRoots and the workspace are readable.
	RestrictReads bool     `json:"restrict_reads,omitempty"`
	ReadRoots     []string `json:"read_roots,omitempty"`
	// NoLocalNetwork also denies loopback and unix-socket networking
	// (without it "network off" still reaches localhost).
	NoLocalNetwork bool `json:"no_local_network,omitempty"`
	// Network allows outbound network access; default false.
	Network bool `json:"network,omitempty"`
	// Impl overrides the Sandbox implementation; nil uses Default().
	Impl Sandbox `json:"-"`
}

// Sandbox wraps an argv with a sandbox profile.
type Sandbox interface {
	// Available reports whether the platform backend exists.
	Available() bool
	// Wrap returns a command running argv under spec's profile.
	Wrap(ctx context.Context, s Spec, argv []string) (*exec.Cmd, error)
}

// Impl resolves spec's implementation (defaults to Default()).
func (s Spec) ImplOrDefault() Sandbox {
	if s.Impl != nil {
		return s.Impl
	}
	return Default()
}

// Default returns the platform backend: Seatbelt on Darwin, bwrap on
// Linux when present, an unavailable stub otherwise.
func Default() Sandbox {
	switch runtime.GOOS {
	case "darwin":
		return seatbelt{}
	case "linux":
		if p, err := exec.LookPath("bwrap"); err == nil {
			return bubblewrap{path: p}
		}
	}
	return unavailable{os: runtime.GOOS}
}

type unavailable struct{ os string }

func (unavailable) Available() bool { return false }

func (u unavailable) Wrap(context.Context, Spec, []string) (*exec.Cmd, error) {
	return nil, schema.Errorf(schema.CodeCapabilityMissing,
		"sandbox unavailable on %s", u.os)
}

// describe renders a human-readable backend+mode summary for startup
// banners, e.g. "seatbelt workspace-write, network off".
func Describe(sb Sandbox, mode Mode, network bool) string {
	if mode == ModeNone || mode == "" {
		return "none (trusted-local)"
	}
	backend := "unavailable"
	switch sb.(type) {
	case seatbelt:
		backend = "seatbelt"
	case bubblewrap:
		backend = "bwrap"
	}
	net := "network off"
	if network {
		net = "network on"
	}
	return backend + " " + string(mode) + ", " + net
}
