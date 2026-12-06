package code

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/tool"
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

// GitTools returns sandboxed repository-inspection tools. Mutating git
// operations and the checkpoint/undo flow are implemented by the interactive
// layer; until then they can be run explicitly through bash with approval.
func GitTools() []tool.Tool {
	return []tool.Tool{
		tool.Typed(tool.Spec{Name: "git_status", Version: "1", Effect: tool.EffectExec, Timeout: 35 * time.Second,
			Description: "Show git branch and short worktree status. Runs in the workspace sandbox."},
			func(ctx context.Context, c tool.Call, _ gitStatusArgs) (tool.Result, error) {
				return runGit(ctx, c, "status", "--short", "--branch")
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
				return runGit(ctx, c, args...)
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
				return runGit(ctx, c, "log", fmt.Sprintf("-n%d", limit), "--oneline", "--decorate=short")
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

func runGit(ctx context.Context, c tool.Call, args ...string) (tool.Result, error) {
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
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0", "GIT_PAGER=cat", "PAGER=cat", "TERM=dumb")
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
