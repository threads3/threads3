// Package remotebox serves remote sandboxes (E2B, Docker/Podman, Daytona,
// Runloop, Modal) to both hosts: the engine's runtime.RemoteExecutor
// (Executor: one sandbox per scope, task and environment, the coding
// tools run inside) and deep agents' deep.SandboxProvider (DeepProvider:
// files plus execute). A provider implements only Driver/Instance — create,
// run a command, read and write files, keep alive, kill; everything else
// (pooling, idle reaping, recreation, tool semantics, grep, windowed
// reads) is here once.
package remotebox

import (
	"context"
	"errors"
	"strings"
	"time"
)

// ErrGone: the sandbox no longer exists (expired, killed). Instances
// return an error matching it with errors.Is; the executor then starts
// over in a fresh sandbox once.
var ErrGone = errors.New("sandbox is gone")

// CreateOptions configures a new sandbox.
type CreateOptions struct {
	// TTL is how long the sandbox may live without a Keepalive (providers
	// without an expiry ignore it).
	TTL      time.Duration
	Internet bool
	// Labels identify the sandbox at the provider (scope, task, key).
	Labels map[string]string
}

// Driver creates sandboxes.
type Driver interface {
	// Name labels the provider in messages ("E2B", "Docker").
	Name() string
	Create(ctx context.Context, o CreateOptions) (Instance, error)
}

// ExecResult is a finished command.
type ExecResult struct {
	ExitCode int
	TimedOut bool
}

// Instance is one live sandbox.
type Instance interface {
	ID() string
	// Exec runs `bash -lc cmd` (or the image's sh) in cwd, passing output
	// chunks (stdout and stderr) to out in arrival order; the ctx deadline
	// bounds the command and ends it as TimedOut.
	Exec(ctx context.Context, cmd, cwd string, out func([]byte)) (ExecResult, error)
	// ReadFile returns a file's bytes (fs.ErrNotExist when missing);
	// WriteFile creates or replaces a file, parent directories included.
	ReadFile(ctx context.Context, path string) ([]byte, error)
	WriteFile(ctx context.Context, path string, data []byte) error
	// Keepalive extends the sandbox's life to ttl from now.
	Keepalive(ctx context.Context, ttl time.Duration) error
	// Kill stops the sandbox; an already gone one is not an error.
	Kill(ctx context.Context) error
}

// ShQuote quotes s for a POSIX shell.
func ShQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }
