package deep

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/backend"
)

// Sandbox is one isolated execution environment (Deep Agents' sandbox
// backend): files plus shell commands.
type Sandbox interface {
	Backend
	Executor
}

// SandboxProvider creates and disposes sandboxes (E2B, a container
// service, ...). Open returns the sandbox for key, creating it when needed
// (fresh = newly created); Close releases it.
type SandboxProvider interface {
	Open(ctx context.Context, key string) (sb Sandbox, fresh bool, err error)
	Close(ctx context.Context, key string) error
}

// SandboxScope is how long a sandbox lives.
type SandboxScope int

const (
	// ScopeThread: one sandbox per conversation thread (default).
	ScopeThread SandboxScope = iota
	// ScopeAssistant: one sandbox per agent, shared by its threads.
	ScopeAssistant
)

// SandboxConfig configures SandboxBackend.
type SandboxConfig struct {
	Provider SandboxProvider
	Scope    SandboxScope
	// Seed files are written into a sandbox when it is created (path →
	// content), e.g. the repository or data the agent works on.
	Seed map[string][]byte
	// Secrets are exported as environment variables for every execute
	// call; they are never written to files and never shown to the model
	// (a secret value echoed in output is replaced by [secret:NAME]).
	Secrets map[string]string
}

// SandboxBackend is a Backend + Executor over sandboxes from a provider,
// one per thread or per agent (SandboxConfig.Scope).
func SandboxBackend(cfg SandboxConfig) *Sandboxes { return &Sandboxes{cfg: cfg} }

// Sandboxes resolves the calling thread's sandbox for each operation.
type Sandboxes struct {
	cfg  SandboxConfig
	mu   sync.Mutex
	open map[string]Sandbox
}

// key is the sandbox key of the agent call ctx belongs to.
func (s *Sandboxes) key(ctx context.Context) string {
	rt := agentkit.RuntimeOf(ctx)
	if rt == nil {
		return "default"
	}
	if s.cfg.Scope == ScopeAssistant {
		return "agent:" + rt.Agent
	}
	return "thread:" + rt.Thread
}

// For returns the sandbox of ctx's thread (or agent), opening and seeding
// it on first use.
func (s *Sandboxes) For(ctx context.Context) (Sandbox, error) {
	return s.ForKey(ctx, s.key(ctx))
}

// ForKey returns the sandbox of key (see For).
func (s *Sandboxes) ForKey(ctx context.Context, key string) (Sandbox, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sb, ok := s.open[key]; ok {
		return sb, nil
	}
	if s.cfg.Provider == nil {
		return nil, fmt.Errorf("deep: sandbox backend without a provider")
	}
	sb, fresh, err := s.cfg.Provider.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	if fresh {
		if err := Upload(ctx, sb, s.cfg.Seed); err != nil {
			return nil, fmt.Errorf("deep: seeding the sandbox: %w", err)
		}
	}
	if s.open == nil {
		s.open = map[string]Sandbox{}
	}
	s.open[key] = sb
	return sb, nil
}

// Release closes the sandbox of key (a finished thread, an idle agent).
func (s *Sandboxes) Release(ctx context.Context, key string) error {
	s.mu.Lock()
	delete(s.open, key)
	s.mu.Unlock()
	return s.cfg.Provider.Close(ctx, key)
}

func (s *Sandboxes) Read(ctx context.Context, p string) ([]byte, error) {
	sb, err := s.For(ctx)
	if err != nil {
		return nil, err
	}
	return sb.Read(ctx, p)
}

func (s *Sandboxes) Write(ctx context.Context, p string, data []byte) error {
	sb, err := s.For(ctx)
	if err != nil {
		return err
	}
	return sb.Write(ctx, p, data)
}

func (s *Sandboxes) Delete(ctx context.Context, p string) error {
	sb, err := s.For(ctx)
	if err != nil {
		return err
	}
	return sb.Delete(ctx, p)
}

func (s *Sandboxes) List(ctx context.Context, dir string, recursive bool) ([]FileInfo, error) {
	sb, err := s.For(ctx)
	if err != nil {
		return nil, err
	}
	return sb.List(ctx, dir, recursive)
}

// Grep searches in the sandbox when it can (one command, not a read per
// file); secrets in matched lines are masked like command output.
func (s *Sandboxes) Grep(ctx context.Context, q GrepQuery) ([]GrepMatch, error) {
	sb, err := s.For(ctx)
	if err != nil {
		return nil, err
	}
	g, ok := sb.(Grepper)
	if !ok {
		return nil, ErrUnsupported
	}
	ms, err := g.Grep(ctx, q)
	for i := range ms {
		ms[i].Text = maskSecrets(s.cfg.Secrets, ms[i].Text)
	}
	return ms, err
}

// Execute runs command with the secrets in its environment; their values
// are masked in the output.
func (s *Sandboxes) Execute(ctx context.Context, command string, timeout time.Duration) (ExecResult, error) {
	sb, err := s.For(ctx)
	if err != nil {
		return ExecResult{}, err
	}
	res, err := sb.Execute(ctx, withEnv(s.cfg.Secrets, command), timeout)
	res.Output = maskSecrets(s.cfg.Secrets, res.Output)
	return res, err
}

// ExecuteStream streams the sandbox's output when it can, masked like
// Execute's: whole lines only, so a secret split across chunks is still
// caught (the rest follows when the command ends).
func (s *Sandboxes) ExecuteStream(ctx context.Context, command string, timeout time.Duration, out func([]byte)) (ExecResult, error) {
	sb, err := s.For(ctx)
	if err != nil {
		return ExecResult{}, err
	}
	var pending []byte
	emit := func(chunk []byte) {
		pending = append(pending, chunk...)
		if i := bytes.LastIndexByte(pending, '\n'); i >= 0 {
			out([]byte(maskSecrets(s.cfg.Secrets, string(pending[:i+1]))))
			pending = slices.Clone(pending[i+1:])
		}
	}
	res, err := backend.ExecuteStream(ctx, sb, withEnv(s.cfg.Secrets, command), timeout, emit)
	if len(pending) > 0 {
		out([]byte(maskSecrets(s.cfg.Secrets, string(pending))))
	}
	res.Output = maskSecrets(s.cfg.Secrets, res.Output)
	return res, err
}

// ReadLines reads a window in the sandbox when it can.
func (s *Sandboxes) ReadLines(ctx context.Context, p string, offset, limit int) (backend.Lines, error) {
	sb, err := s.For(ctx)
	if err != nil {
		return backend.Lines{}, err
	}
	if lr, ok := sb.(backend.LineReader); ok {
		return lr.ReadLines(ctx, p, offset, limit)
	}
	return backend.Lines{}, ErrUnsupported
}

// withEnv prefixes command with exports of env (sorted, single-quoted).
func withEnv(env map[string]string, command string) string {
	if len(env) == 0 {
		return command
	}
	var b strings.Builder
	for _, k := range slices.Sorted(maps.Keys(env)) {
		fmt.Fprintf(&b, "export %s='%s'; ", k, strings.ReplaceAll(env[k], "'", `'\''`))
	}
	return b.String() + command
}

func maskSecrets(env map[string]string, out string) string {
	for _, k := range slices.Sorted(maps.Keys(env)) {
		if v := env[k]; len(v) >= 4 {
			out = strings.ReplaceAll(out, v, "[secret:"+k+"]")
		}
	}
	return out
}

// Upload writes files into a backend (seeding a sandbox, handing inputs
// to an agent): one batch with a backend.BatchWriter, else up to 8 files
// at a time.
func Upload(ctx context.Context, b Backend, files map[string][]byte) error {
	clean := make(map[string][]byte, len(files))
	for p, data := range files {
		clean[cleanPath(p)] = data
	}
	return backend.WriteFiles(ctx, b, clean)
}

// Download reads every file under dir (retrieving an agent's artifacts):
// path → content; one batch with a backend.BatchReader, else up to 8
// files at a time.
func Download(ctx context.Context, b Backend, dir string) (map[string][]byte, error) {
	files, err := b.List(ctx, cleanPath(dir), true)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, f := range files {
		if !f.IsDir {
			paths = append(paths, f.Path)
		}
	}
	return backend.ReadFiles(ctx, b, paths)
}

var _ Sandbox = (*Sandboxes)(nil)
