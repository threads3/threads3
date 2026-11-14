// Package harness runs the coding eval set: each task's repo is copied
// into a fresh git workspace, the default coding agent (the same
// definition the CLI uses) works on the task prompt, and the task is
// graded by an independent script (grade.sh) the agent never sees.
package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/threads3/framework/local"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/presets"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// Task is one eval task loaded from <dir>/task.json.
type Task struct {
	ID         string            `json:"id"`
	Category   string            `json:"category"`
	Split      string            `json:"split"`
	Lang       string            `json:"lang"`
	Prompt     string            `json:"prompt"`
	TimeoutSec int               `json:"timeout_sec"`
	MaxTurns   int               `json:"max_turns"`
	Protected  []string          `json:"protected"`
	Dirty      map[string]string `json:"dirty"`
	// Dir is the task directory (repo/, hidden/, grading extras).
	Dir string `json:"-"`
}

// LoadTasks reads every <dir>/*/task.json, sorted by id.
func LoadTasks(dir string) ([]Task, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*", "task.json"))
	if err != nil {
		return nil, err
	}
	var tasks []Task
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var t Task
		if err := json.Unmarshal(b, &t); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		t.Dir = filepath.Dir(p)
		if t.Lang == "" {
			t.Lang = "go"
		}
		if t.TimeoutSec <= 0 {
			t.TimeoutSec = 600
		}
		if t.MaxTurns <= 0 {
			t.MaxTurns = 30
		}
		tasks = append(tasks, t)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })
	return tasks, nil
}

// Options configures RunTask.
type Options struct {
	Model      model.Model
	ModelLabel string // e.g. "openrouter/nvidia/nemotron-3-ultra-550b-a55b:free"
	// GradeScript is the path to grade.sh.
	GradeScript string
	// OutDir receives per-attempt transcripts and diffs.
	OutDir  string
	Mode    policy.Mode  // default full-auto
	Sandbox sandbox.Mode // default workspace-write
	// KeepWorkspace leaves the task workspace on disk.
	KeepWorkspace bool
	// ConfigDir isolates the agent's user config (global AGENTS.md,
	// skills, memories); "" creates a fresh empty dir per attempt.
	ConfigDir string
}

// Result is one graded attempt.
type Result struct {
	ID       string `json:"id"`
	Category string `json:"category"`
	Split    string `json:"split"`
	Attempt  int    `json:"attempt"`
	Model    string `json:"model"`
	// Pass is the grading verdict (independent of the run status).
	Pass bool `json:"pass"`
	// InfraError marks attempts that failed for provider/infra reasons
	// (rate limits, outages, harness errors); summaries report them
	// separately instead of counting them as task failures.
	InfraError      string         `json:"infra_error,omitempty"`
	GradeOutput     string         `json:"grade_output"`
	RunStatus       string         `json:"run_status"`
	ErrorCode       string         `json:"error_code,omitempty"`
	ErrorMessage    string         `json:"error_message,omitempty"`
	Turns           int            `json:"turns"`
	Usage           schema.Usage   `json:"usage"`
	WallSec         float64        `json:"wall_sec"`
	ToolCalls       map[string]int `json:"tool_calls"`
	FailedToolCalls int            `json:"failed_tool_calls"`
	Workspace       string         `json:"workspace,omitempty"`
}

// RunTask executes and grades one attempt of t.
func RunTask(ctx context.Context, t Task, attempt int, opt Options) Result {
	res := Result{ID: t.ID, Category: t.Category, Split: t.Split,
		Attempt: attempt, Model: opt.ModelLabel, ToolCalls: map[string]int{}}
	if opt.Mode == "" {
		opt.Mode = policy.ModeFullAuto
	}
	if opt.Sandbox == "" {
		opt.Sandbox = sandbox.ModeWorkspaceWrite
	}

	ws, err := prepareWorkspace(t)
	if err != nil {
		res.InfraError = "prepare workspace: " + err.Error()
		return res
	}
	res.Workspace = ws
	if !opt.KeepWorkspace {
		defer os.RemoveAll(ws)
	}
	stateDir, err := os.MkdirTemp("", "t3-eval-state-")
	if err != nil {
		res.InfraError = err.Error()
		return res
	}
	defer os.RemoveAll(stateDir)

	start := time.Now()
	view, runErr := runAgent(ctx, t, ws, stateDir, opt)
	res.WallSec = time.Since(start).Seconds()
	if runErr != nil {
		res.InfraError = runErr.Error()
	}
	if view != nil {
		fillRunMetrics(&res, *view)
		if opt.OutDir != "" {
			name := fmt.Sprintf("%s-%d", t.ID, attempt)
			if b, err := json.MarshalIndent(view, "", "  "); err == nil {
				_ = os.WriteFile(filepath.Join(opt.OutDir, name+".run.json"), b, 0o644)
			}
			_ = os.WriteFile(filepath.Join(opt.OutDir, name+".diff"), workspaceDiff(ws), 0o644)
		}
	}

	final := ""
	if view != nil {
		final = view.Record.Result
	}
	res.Pass, res.GradeOutput = grade(ctx, opt.GradeScript, t.Dir, ws, final)
	return res
}

// prepareWorkspace copies repo/ into a fresh git repository with one
// baseline commit, then writes the task's uncommitted "dirty" files.
func prepareWorkspace(t Task) (string, error) {
	ws, err := os.MkdirTemp("", "t3-eval-"+t.ID+"-")
	if err != nil {
		return "", err
	}
	if err := copyTree(filepath.Join(t.Dir, "repo"), ws); err != nil {
		return ws, err
	}
	git := func(args ...string) error {
		cmd := exec.Command("git", args...)
		cmd.Dir = ws
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=eval", "GIT_AUTHOR_EMAIL=eval@threads3.invalid",
			"GIT_COMMITTER_NAME=eval", "GIT_COMMITTER_EMAIL=eval@threads3.invalid")
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("git %s: %v: %s", strings.Join(args, " "), err, out)
		}
		return nil
	}
	for _, args := range [][]string{
		{"init", "-q"}, {"add", "-A"}, {"commit", "-q", "-m", "baseline"},
	} {
		if err := git(args...); err != nil {
			return ws, err
		}
	}
	for rel, body := range t.Dirty {
		if err := os.WriteFile(filepath.Join(ws, rel), []byte(body), 0o644); err != nil {
			return ws, err
		}
	}
	return ws, nil
}

func copyTree(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, b, 0o644)
	})
}

// runAgent drives one run of the default coding agent to a terminal
// state. A returned error is an infrastructure failure; task-level
// failures are reported through the view.
func runAgent(ctx context.Context, t Task, ws, stateDir string, opt Options) (*runtime.RunView, error) {
	cfgDir := opt.ConfigDir
	if cfgDir == "" {
		d, err := os.MkdirTemp("", "t3-eval-config-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(d)
		cfgDir = d
	}
	cli, err := local.Open(ctx, local.Config{
		Workspace: ws, StateDir: stateDir, Model: opt.Model,
		Coding: true, NoMCP: true, NoHooks: true, ConfigDir: cfgDir, Engine: runtime.Config{SandboxRoots: presets.SandboxRoots()},
	})
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	defer cli.Close()

	timeout := time.Duration(t.TimeoutSec) * time.Second
	def := presets.CodingDefinition(opt.Mode, opt.Sandbox)
	def.Budget.MaxTurns = t.MaxTurns
	def.Budget.MaxActiveTime = timeout

	ref, err := cli.Start(ctx, def, t.Prompt, "")
	if err != nil {
		return nil, fmt.Errorf("start: %w", err)
	}
	wctx, cancel := context.WithTimeout(ctx, timeout+30*time.Second)
	defer cancel()
	v, err := cli.WaitTerminal(wctx, ref.RunID)
	if err != nil {
		// Wall-clock timeout (e.g. stuck waiting): cancel and collect.
		_ = cli.Cancel(context.Background(), ref.RunID)
		cctx, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		if v2, err2 := cli.WaitTerminal(cctx, ref.RunID); err2 == nil {
			return &v2, nil
		}
		v3, gerr := cli.Get(context.Background(), ref.RunID)
		if gerr != nil {
			return nil, fmt.Errorf("wait: %w", err)
		}
		return &v3, nil
	}
	return &v, nil
}

// infraCodes are run failures caused by the provider, not the agent.
var infraCodes = map[schema.Code]bool{
	schema.CodeRateLimited:         true,
	schema.CodeProviderUnavailable: true,
}

func fillRunMetrics(res *Result, v runtime.RunView) {
	res.RunStatus = v.Record.Status
	res.Turns = v.Record.Turn
	res.Usage = v.Record.Usage
	if e := v.Record.Error; e != nil {
		res.ErrorCode, res.ErrorMessage = string(e.Code), e.Message
		// Provider outages always count as infra; so does any failure
		// before the first model turn completed (unknown/retired model,
		// bad credentials) — the agent never got to act.
		if res.InfraError == "" && (infraCodes[e.Code] || v.Record.Turn == 0) {
			res.InfraError = string(e.Code) + ": " + e.Message
		}
	}
	for _, c := range v.Calls {
		res.ToolCalls[c.Name]++
		if c.Status == store.CallFailed || c.Status == store.CallDenied ||
			(c.Result != nil && c.Result.IsError) {
			res.FailedToolCalls++
		}
	}
}

// workspaceDiff renders the agent's changes (tracked and untracked)
// against the baseline commit, excluding runtime state.
func workspaceDiff(ws string) []byte {
	run := func(args ...string) []byte {
		cmd := exec.Command("git", args...)
		cmd.Dir = ws
		out, _ := cmd.CombinedOutput()
		return out
	}
	run("add", "-A", "-N", "--", ".", ":(exclude).threads3")
	return run("diff", "--", ".", ":(exclude).threads3")
}

// grade runs grade.sh; pass is exit status 0. The output tail is kept
// for failure analysis.
func grade(ctx context.Context, script, taskDir, ws, finalMessage string) (bool, string) {
	gctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	// The agent's final message is available to check_extra.sh via
	// FINAL_MESSAGE_FILE (for tasks graded on what the agent reports).
	mf, err := os.CreateTemp("", "t3-final-")
	if err != nil {
		return false, "grader error: " + err.Error()
	}
	defer os.Remove(mf.Name())
	mf.WriteString(finalMessage)
	mf.Close()
	cmd := exec.CommandContext(gctx, "bash", script, taskDir, ws)
	cmd.Env = append(os.Environ(), "FINAL_MESSAGE_FILE="+mf.Name())
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	err = cmd.Run()
	out := tail(buf.String(), 40)
	var ee *exec.ExitError
	if err != nil && !errors.As(err, &ee) {
		return false, "grader error: " + err.Error() + "\n" + out
	}
	return err == nil, out
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
