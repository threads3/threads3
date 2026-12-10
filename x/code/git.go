package code

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/tools/coding"
)

const gitOutputLimit = 64 << 10

type gitStatusArgs struct{}
type gitDiffArgs struct {
	Path   string `json:"path,omitempty" desc:"single repository-relative path"`
	Staged bool   `json:"staged,omitempty" desc:"show the index instead of the worktree"`
}
type gitLogArgs struct {
	Limit int `json:"limit,omitempty" desc:"maximum commits, default 20, maximum 100"`
}

// GitConfig configures the process environment used by fixed-argv repository
// inspection. It is intentionally much narrower than shell configuration:
// these tools do not need inherited credentials or arbitrary variables, but
// they do need a writable scratch location for Git text-conversion helpers.
type GitConfig struct {
	// TempDir is exported as TMPDIR. When empty, Git still receives the scrubbed
	// ambient environment but no scratch redirection.
	TempDir string
}

// GitTools returns sandboxed repository-inspection tools. Mutating git
// operations and the checkpoint/undo flow are implemented by the interactive
// layer; until then they can be run explicitly through bash with approval.
func GitTools() []tool.Tool { return GitToolsWith(GitConfig{}) }

// GitToolsWith is GitTools with explicit process-environment topology. x/code
// uses it to keep Git scratch inside the same agent-owned directory as shell
// commands instead of exposing the host's shared scratch tree.
func GitToolsWith(cfg GitConfig) []tool.Tool {
	return []tool.Tool{
		tool.Typed(tool.Spec{Name: "git_status", Version: "1", Effect: tool.EffectExec, Timeout: 35 * time.Second,
			Description: "Show git branch and short worktree status. Runs in the workspace sandbox."},
			func(ctx context.Context, c tool.Call, _ gitStatusArgs) (tool.Result, error) {
				return runGit(ctx, c, cfg, "status", "--short", "--branch")
			}),
		tool.Typed(tool.Spec{Name: "git_diff", Version: "1", Effect: tool.EffectExec, Timeout: 35 * time.Second,
			Description: "Show a git diff for the worktree or index. Runs in the workspace sandbox."},
			func(ctx context.Context, c tool.Call, in gitDiffArgs) (tool.Result, error) {
				args := []string{"-c", "diff.external=", "diff", "--no-ext-diff"}
				if in.Staged {
					args = append(args, "--staged")
				}
				if in.Path != "" {
					if err := validGitPath(in.Path); err != nil {
						return tool.TextResult(err.Error(), true), nil
					}
					args = append(args, "--", ":/"+filepath.ToSlash(filepath.Clean(in.Path)))
				}
				return runGit(ctx, c, cfg, args...)
			}),
		tool.Typed(tool.Spec{Name: "git_log", Version: "1", Effect: tool.EffectExec, Timeout: 35 * time.Second,
			Description: "Show recent git commits in one-line format. Runs in the workspace sandbox."},
			func(ctx context.Context, c tool.Call, in gitLogArgs) (tool.Result, error) {
				limit := in.Limit
				if limit <= 0 {
					limit = 20
				}
				if limit > 100 {
					limit = 100
				}
				return runGit(ctx, c, cfg, "log", fmt.Sprintf("-n%d", limit), "--oneline", "--decorate=short")
			}),
	}
}

func validGitPath(p string) error {
	clean := filepath.Clean(p)
	slash := filepath.ToSlash(clean)
	if filepath.IsAbs(clean) || slash == ".." || strings.HasPrefix(slash, "../") || strings.HasPrefix(slash, ":") {
		return fmt.Errorf("invalid arguments: path %q must stay inside the repository and use no pathspec magic", p)
	}
	return nil
}

func runGit(ctx context.Context, c tool.Call, cfg GitConfig, args ...string) (tool.Result, error) {
	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	argv := append([]string{"-c", "core.fsmonitor=false"}, args...)
	var cmd *exec.Cmd
	if s := c.Sandbox; s != nil && s.Mode != "" && s.Mode != sandbox.ModeNone {
		impl := s.ImplOrDefault()
		if !impl.Available() {
			return tool.TextResult("capability_missing: sandbox unavailable", true), nil
		}
		var err error
		cmd, err = impl.Wrap(tctx, *s, append([]string{"git"}, argv...))
		if err != nil {
			return tool.TextResult(fmt.Sprintf("sandbox: %v", err), true), nil
		}
	} else {
		cmd = exec.CommandContext(tctx, "git", argv...)
	}
	cmd.Dir = c.Workdir
	// Fixed-argv Git is still model-influenced because repository configuration
	// can select text converters and credential helpers. Give it the same
	// secret-scrubbed environment as bash rather than ambient provider keys;
	// the few deterministic variables below then make local inspection stable.
	// TMPDIR is part of the sandbox topology: without this override, a
	// network-restricted macOS sandbox cannot read back scratch files that
	// `git diff --staged` creates for text conversion.
	overrides := map[string]string{
		"GIT_OPTIONAL_LOCKS": "0",
		"GIT_PAGER":          "cat",
		"PAGER":              "cat",
		"TERM":               "dumb",
	}
	if cfg.TempDir != "" {
		overrides["TMPDIR"] = cfg.TempDir
	}
	env := coding.ShellEnvironment(nil, overrides)
	// Numbered GIT_CONFIG_KEY/VALUE pairs are configuration injection, not
	// ordinary process topology. The secret scrub already removes the KEY half
	// of that protocol; retaining only COUNT (or only VALUE) makes every git
	// invocation fail before status/diff/log starts. Drop the complete numbered
	// protocol instead of trying to infer which values are safe repository
	// settings and which are credentials or command configuration.
	env = slices.DeleteFunc(env, func(entry string) bool {
		name, _, _ := strings.Cut(entry, "=")
		return name == "GIT_CONFIG_COUNT" || strings.HasPrefix(name, "GIT_CONFIG_KEY_") || strings.HasPrefix(name, "GIT_CONFIG_VALUE_")
	})
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	text := string(out)
	if len(text) > gitOutputLimit {
		text = clip.Bytes(text, gitOutputLimit/2) + "\n... [output truncated] ...\n" + clip.Tail(text, gitOutputLimit/2)
	}
	if tctx.Err() == context.DeadlineExceeded {
		return tool.TextResult(text+"\n[timed out]", true), nil
	}
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return tool.TextResult(fmt.Sprintf("%s\n[exit code: %d]", text, ee.ExitCode()), true), nil
		}
		return tool.TextResult(fmt.Sprintf("%s\ngit: %v", text, err), true), nil
	}
	return tool.TextResult(text, false), nil
}
