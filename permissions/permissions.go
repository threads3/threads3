// Package permissions is the approval-rule store shared by the local CLI
// and the app: policy.Rule lists read live from three files —
// <configDir>/permissions.json (user, every workspace),
// <workspace>/.threads3/permissions.local.json (this workspace, ignored in
// git) and <workspace>/.threads3/permissions.json (shared with the repo —
// its allow rules apply only while sha-trusted, deny/ask always). Engine
// gating merges them at decision time, so a rule saved mid-run applies to
// the next call.
package permissions

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/trustpin"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/schema"
)

// Scope names the rule layer.
const (
	ScopeUser   = "user"   // <configDir>/permissions.json
	ScopeLocal  = "local"  // <ws>/.threads3/permissions.local.json (not committed)
	ScopeShared = "shared" // <ws>/.threads3/permissions.json (repo file, allow rules need trust)
)

const (
	trustFile   = "trusted-permissions.json"
	maxRules    = 200
	maxTool     = 80
	maxCommands = 20
	maxCommand  = 200
)

// UserPath is the global rules file (every workspace).
func UserPath(configDir string) string { return filepath.Join(configDir, "permissions.json") }

// LocalPath is this workspace's personal rules file (ignored in git).
func LocalPath(workspace string) string {
	return filepath.Join(workspace, ".threads3", "permissions.local.json")
}

// SharedPath is the repo's shared rules file.
func SharedPath(workspace string) string {
	return filepath.Join(workspace, ".threads3", "permissions.json")
}

// localGitignore is the .gitignore line local.Open adds to .threads3.
const LocalGitignore = "permissions.local.json\n"

// file is one rules file.
type file struct {
	Rules []policy.Rule `json:"rules"`
}

// Check validates rules: tool glob, a known decision, limits, and command
// prefixes only on allow rules for bash-style tools.
func Check(rules []policy.Rule) error {
	if len(rules) > maxRules {
		return schema.Errorf(schema.CodeInvalidInput, "too many rules (max %d)", maxRules)
	}
	for i, r := range rules {
		where := fmt.Sprintf("rule %d (%q)", i+1, r.Tool)
		if r.Tool == "" || len(r.Tool) > maxTool {
			return schema.Errorf(schema.CodeInvalidInput, "%s: tool must be a glob of 1-%d chars", where, maxTool)
		}
		if _, err := path.Match(r.Tool, "x"); err != nil {
			return schema.Errorf(schema.CodeInvalidInput, "%s: bad glob: %v", where, err)
		}
		switch r.Decision {
		case policy.DecisionAllow, policy.DecisionDeny, policy.DecisionAsk:
		default:
			return schema.Errorf(schema.CodeInvalidInput, "%s: decision must be allow, ask or deny", where)
		}
		if len(r.Command) == 0 {
			continue
		}
		if r.Decision != policy.DecisionAllow {
			return schema.Errorf(schema.CodeInvalidInput, "%s: command prefixes need decision allow", where)
		}
		if r.Tool != "bash" && !strings.HasPrefix(r.Tool, "bash:") {
			return schema.Errorf(schema.CodeInvalidInput, "%s: command prefixes only apply to bash rules", where)
		}
		if len(r.Command) > maxCommands {
			return schema.Errorf(schema.CodeInvalidInput, "%s: at most %d command prefixes", where, maxCommands)
		}
		for _, c := range r.Command {
			if strings.TrimSpace(c) == "" || len(c) > maxCommand {
				return schema.Errorf(schema.CodeInvalidInput, "%s: command prefixes must be 1-%d chars", where, maxCommand)
			}
		}
	}
	return nil
}

// State is what the settings UI shows.
type State struct {
	UserRules     []policy.Rule `json:"user_rules"`
	LocalRules    []policy.Rule `json:"local_rules"`
	SharedRules   []policy.Rule `json:"shared_rules"`
	UserPath      string        `json:"user_path"`
	LocalPath     string        `json:"local_path"`
	SharedPath    string        `json:"shared_path"`
	SharedExists  bool          `json:"shared_exists"`
	SharedTrusted bool          `json:"shared_trusted"`
	SharedError   string        `json:"shared_error,omitempty"`
}

// Loader reads and caches the three files per workspace.
type Loader struct {
	configDir, workspace string
	mu                   sync.Mutex
	stamps               map[string]fileStamp
	user, local, shared  file
	sharedErr            string
	trusted              bool
}

type fileStamp struct {
	mtime time.Time
	size  int64
}

// NewLoader returns the rules loader of one workspace; configDir may be ""
// (only workspace files then).
func NewLoader(configDir, workspace string) *Loader {
	return &Loader{configDir: configDir, workspace: workspace, stamps: map[string]fileStamp{}}
}

func (l *Loader) read(path string, dst *file) {
	st, err := os.Stat(path)
	if err != nil {
		*dst = file{}
		delete(l.stamps, path)
		return
	}
	if s := l.stamps[path]; s.mtime.Equal(st.ModTime()) && s.size == st.Size() {
		return // unchanged
	}
	*dst = file{}
	if raw, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(raw, dst)
	}
	l.stamps[path] = fileStamp{mtime: st.ModTime(), size: st.Size()}
}

// reload refreshes the caches (called under l.mu).
func (l *Loader) reload() {
	if l.configDir != "" {
		l.read(UserPath(l.configDir), &l.user)
	}
	l.read(LocalPath(l.workspace), &l.local)
	l.shared, l.sharedErr, l.trusted = file{}, "", false
	if raw, err := os.ReadFile(SharedPath(l.workspace)); err == nil {
		if err := json.Unmarshal(raw, &l.shared); err != nil {
			l.shared, l.sharedErr = file{}, err.Error()
		}
		sum := sha256.Sum256(raw)
		l.trusted = l.pinned(l.workspace) == hex.EncodeToString(sum[:])
	}
}

func (l *Loader) pinned(key string) string {
	tf, err := readTrust(l.configDir)
	if err != nil {
		return ""
	}
	return tf[key]
}

// Rules returns the effective allow/deny/ask rules for the workspace:
// user + local always; shared deny/ask rules always, shared allow rules
// only while the file is trusted.
func (l *Loader) Rules() []policy.Rule {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reload()
	out := make([]policy.Rule, 0, len(l.user.Rules)+len(l.local.Rules)+len(l.shared.Rules))
	out = append(out, l.user.Rules...)
	out = append(out, l.local.Rules...)
	for _, r := range l.shared.Rules {
		if r.Decision != policy.DecisionAllow || l.trusted {
			out = append(out, r)
		}
	}
	return out
}

// State reads the current view (uncached paths included).
func (l *Loader) State() State {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reload()
	st := State{
		UserRules: l.user.Rules, LocalRules: l.local.Rules, SharedRules: l.shared.Rules,
		SharedTrusted: l.trusted, SharedError: l.sharedErr,
	}
	if l.configDir != "" {
		st.UserPath = UserPath(l.configDir)
	}
	st.LocalPath, st.SharedPath = LocalPath(l.workspace), SharedPath(l.workspace)
	if _, err := os.Stat(st.SharedPath); err == nil {
		st.SharedExists = true
	}
	return st
}

func (l *Loader) path(scope string) (string, error) {
	switch scope {
	case ScopeUser:
		if l.configDir == "" {
			return "", schema.Errorf(schema.CodeInvalidInput, "no user config directory")
		}
		return UserPath(l.configDir), nil
	case ScopeLocal:
		return LocalPath(l.workspace), nil
	case ScopeShared:
		return SharedPath(l.workspace), nil
	}
	return "", schema.Errorf(schema.CodeInvalidInput, "scope must be user, local or shared")
}

// Set validates and writes a scope's rules atomically; a shared write is
// re-pinned automatically (an API/UI edit is the user's own action).
func (l *Loader) Set(scope string, rules []policy.Rule) error {
	if err := Check(rules); err != nil {
		return err
	}
	p, err := l.path(scope)
	if err != nil {
		return err
	}
	out, err := json.MarshalIndent(file{Rules: rules}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, out, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, p); err != nil {
		return err
	}
	if scope == ScopeShared {
		return l.Trust()
	}
	return nil
}

// Trust pins the shared file's current digest (allow rules apply).
func (l *Loader) Trust() error {
	if l.configDir == "" {
		return schema.Errorf(schema.CodeInvalidInput, "no user config directory")
	}
	_, err := trustpin.Pin(l.configDir, trustFile, l.workspace, SharedPath(l.workspace))
	return err
}

func readTrust(configDir string) (map[string]string, error) {
	// trustpin.read is unexported; Check+Pin are the API, but a direct read
	// needs the same file: mirror its format {"trusted": {key: sha256hex}}.
	raw, err := os.ReadFile(filepath.Join(configDir, trustFile))
	if err != nil {
		return map[string]string{}, nil
	}
	var tf struct {
		Trusted map[string]string `json:"trusted"`
	}
	if err := json.Unmarshal(raw, &tf); err != nil {
		return nil, err
	}
	return tf.Trusted, nil
}

// safeRedirect is a whole-word redirection Suggest may drop (the same set
// the policy's compound matching ignores).
func safeRedirect(w string) bool {
	switch w {
	case "2>&1", "1>&2", ">/dev/null", "2>/dev/null", "&>/dev/null":
		return true
	}
	return false
}

// risky is a word whose bare prefix would allow far too much; commands
// starting with it are remembered verbatim instead.
var risky = map[string]bool{
	"rm": true, "rmdir": true, "mv": true, "dd": true, "chmod": true, "chown": true,
	"sudo": true, "curl": true, "wget": true, "sh": true, "bash": true, "zsh": true,
	"eval": true, "exec": true, "ssh": true, "scp": true, "sftp": true, "kill": true,
	"python": true, "python3": true, "perl": true, "ruby": true, "node": true,
}

// twoWord keeps "<tool> <subcommand>" as the suggested prefix.
var twoWord = map[string]bool{
	"git": true, "go": true, "npm": true, "npx": true, "pnpm": true, "yarn": true,
	"bun": true, "deno": true, "cargo": true, "pip": true, "pip3": true,
	"docker": true, "kubectl": true, "gh": true, "brew": true, "make": true,
}

// Suggest returns the command prefixes an "always allow" rule should carry
// for a bash command line: one prefix per chain step (bare `cd` steps need
// none). Two-word tools keep their subcommand ("go test"), risky words the
// whole step verbatim, everything else the first word.
func Suggest(command string) []string {
	var out []string
	seen := map[string]bool{}
	var words []string
	for _, w := range strings.Fields(command) {
		if !safeRedirect(w) {
			words = append(words, w)
		}
	}
	for _, seg := range strings.FieldsFunc(strings.Join(words, " "), func(r rune) bool { return r == ';' || r == '&' || r == '|' }) {
		w := strings.Fields(seg)
		if len(w) == 0 || (w[0] == "cd" && len(w) <= 2) {
			continue
		}
		var p string
		switch {
		case risky[w[0]] || strings.ContainsAny(strings.Join(w, " "), "$`<>(){}\n\\"):
			p = strings.Join(w, " ")
		case twoWord[w[0]] && len(w) > 1:
			p = w[0] + " " + w[1]
		default:
			p = w[0]
		}
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	return out
}
