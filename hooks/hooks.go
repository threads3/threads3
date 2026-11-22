// Package hooks is the Claude-Code-style tool-hook layer: user
// (<configDir>/hooks.json) and trusted project (<ws>/.threads3/hooks.json)
// configs declare PreToolUse/PostToolUse commands matched by tool-name
// glob. Hooks run `bash -c` in the call's workdir, NOT sandboxed (the
// user's own commands — same trust bar as hooks they would write
// themselves).
package hooks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/internal/trustpin"
)

// Event names.
const (
	EventPreToolUse  = "PreToolUse"
	EventPostToolUse = "PostToolUse"
	// Lifecycle events: hooks with matcher "" or "*" run at the point
	// named (a tool glob never matches them). UserPromptSubmit's deny
	// verdict blocks the prompt; SessionStart and Stop are informational.
	EventUserPromptSubmit = "UserPromptSubmit"
	EventSessionStart     = "SessionStart"
	EventStop             = "Stop"
)

// Hook is one command bound to a matcher glob.
type Hook struct {
	Matcher string `json:"matcher"` // tool-name glob, e.g. "bash" or "edit_*"
	Command string `json:"command"` // bash -c body
	Timeout int    `json:"timeout"` // seconds; 0 → 30, capped at 120
	// Scope is "project" when the entry came from the workspace file.
	Scope string `json:"-"`
	Path  string `json:"-"`
}

// fileConfig mirrors {"hooks": {"PreToolUse": [...], "PostToolUse": [...]}}.
type fileConfig struct {
	Hooks map[string][]Hook `json:"hooks"`
}

// Result is a loaded hook set plus non-fatal warnings.
type Result struct {
	ByEvent  map[string][]Hook // EventPreToolUse/EventPostToolUse
	Skipped  []string          // untrusted project file, overflow, bad entries
	Paths    []string          // files consulted (existing)
	Trusted  bool              // project file currently trusted
	Preview  string            // project file content preview (≤4 KiB)
	UserPath string
	ProjPath string
}

const maxHooksPerEvent = 32
const previewCap = 4 << 10

// Load reads user + project hook files. The project file applies only
// when its sha is pinned in <configDir>/trusted-hooks.json (TrustProject).
func Load(configDir, workspace string) (*Result, error) {
	res := &Result{ByEvent: map[string][]Hook{}}
	res.UserPath = filepath.Join(configDir, "hooks.json")
	if workspace != "" {
		res.ProjPath = filepath.Join(workspace, ".threads3", "hooks.json")
	}
	if err := loadFile(res.UserPath, "user", res); err != nil {
		return nil, err
	}
	if res.ProjPath != "" && fileExists(res.ProjPath) {
		raw, _ := os.ReadFile(res.ProjPath)
		if len(raw) > previewCap {
			raw = raw[:previewCap]
		}
		res.Preview = string(raw)
		abs, err := filepath.Abs(workspace)
		if err != nil {
			return nil, err
		}
		trusted, err := trustpin.Check(configDir, "trusted-hooks.json", abs, res.ProjPath)
		if err != nil {
			return nil, err
		}
		res.Trusted = trusted
		if !trusted {
			res.Skipped = append(res.Skipped,
				fmt.Sprintf("project hooks %s skipped (untrusted)", res.ProjPath))
		} else if err := loadFile(res.ProjPath, "project", res); err != nil {
			return nil, err
		}
	}
	for ev := range res.ByEvent {
		sort.SliceStable(res.ByEvent[ev], func(i, j int) bool {
			a, b := res.ByEvent[ev][i], res.ByEvent[ev][j]
			return a.Path < b.Path
		})
		if len(res.ByEvent[ev]) > maxHooksPerEvent {
			res.Skipped = append(res.Skipped,
				fmt.Sprintf("%s: %d hooks exceed %d; extra dropped", ev, len(res.ByEvent[ev]), maxHooksPerEvent))
			res.ByEvent[ev] = res.ByEvent[ev][:maxHooksPerEvent]
		}
	}
	return res, nil
}

func loadFile(path, scope string, res *Result) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("hooks %s: %w", path, err)
	}
	var fc fileConfig
	if err := json.Unmarshal(raw, &fc); err != nil {
		return fmt.Errorf("hooks %s: %w", path, err)
	}
	res.Paths = append(res.Paths, path)
	for ev, list := range fc.Hooks {
		switch ev {
		case EventPreToolUse, EventPostToolUse, EventUserPromptSubmit, EventSessionStart, EventStop:
		default:
			res.Skipped = append(res.Skipped, fmt.Sprintf("unknown event %q in %s", ev, path))
			continue
		}
		toolEvent := ev == EventPreToolUse || ev == EventPostToolUse
		for i, h := range list {
			if h.Command == "" || (toolEvent && h.Matcher == "") {
				res.Skipped = append(res.Skipped,
					fmt.Sprintf("hooks %s: %s[%d] needs %s", path, ev, i,
						map[bool]string{true: "matcher+command", false: "command"}[toolEvent]))
				continue
			}
			if !toolEvent {
				h.Matcher = "*" // lifecycle hooks have no tool to match
			}
			h.Scope, h.Path = scope, path
			res.ByEvent[ev] = append(res.ByEvent[ev], h)
		}
	}
	return nil
}

func fileExists(p string) bool { _, err := os.Stat(p); return err == nil }

// TrustProject pins the workspace hooks.json digest into trusted-hooks.json.
func TrustProject(configDir, workspace string) (string, error) {
	projPath := filepath.Join(workspace, ".threads3", "hooks.json")
	abs, err := filepath.Abs(workspace)
	if err != nil {
		return "", err
	}
	return trustpin.Pin(configDir, "trusted-hooks.json", abs, projPath)
}

// Decision is a pre-hook verdict; strictest wins across hooks.
type Decision int

const (
	DecNone Decision = iota // no objection
	DecAsk                  // force approval even in full-auto
	DecDeny                 // block the call (stderr/JSON reason) — strictest
)

// Outcome is one hook execution's result.
type Outcome struct {
	ExitCode int
	Stdout   string // ≤ 64 KiB
	Stderr   string // ≤ 64 KiB
	Duration time.Duration
	Decision Decision // PreToolUse: parsed verdict
	Reason   string
	Err      error // spawn/timeout failures → hook.error + fail-open
}

// Input is the JSON payload piped to the hook's stdin.
type Input struct {
	Event   string          `json:"event"`
	Tool    string          `json:"tool"`
	Input   json.RawMessage `json:"input"`
	RunID   string          `json:"run_id"`
	TaskID  string          `json:"task_id"`
	Workdir string          `json:"workdir"`
	Result  *PostResult     `json:"result,omitempty"`
	// Prompt is the user message (UserPromptSubmit).
	Prompt string `json:"prompt,omitempty"`
	// Status is the terminal run status (Stop).
	Status string `json:"status,omitempty"`
}

// PostResult carries the tool outcome to PostToolUse hooks.
type PostResult struct {
	Text    string `json:"text"` // ≤ 64 KiB
	IsError bool   `json:"is_error"`
}

const ioCap = 64 << 10

// Run executes one hook: `bash -c <command>` in workdir, env
// THREADS3_HOOK_EVENT / THREADS3_TOOL_NAME / THREADS3_RUN_ID /
// THREADS3_WORKSPACE set, stdin gets the JSON Input. Hooks are the
// user's own commands — they run as the user, NOT inside the agent
// sandbox. Timeout defaults to 30 s, capped at 120 s; the process group
// is killed on timeout.
func Run(ctx context.Context, h Hook, event string, in Input) Outcome {
	to := time.Duration(h.Timeout) * time.Second
	if to <= 0 {
		to = 30 * time.Second
	}
	if to > 120*time.Second {
		to = 120 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, to)
	defer cancel()
	start := time.Now()
	cmd := exec.Command("bash", "-c", h.Command) // user's own command; not sandboxed
	setProcessGroup(cmd)
	cmd.Dir = in.Workdir
	cmd.Env = append(os.Environ(),
		"THREADS3_HOOK_EVENT="+event,
		"THREADS3_TOOL_NAME="+in.Tool,
		"THREADS3_RUN_ID="+in.RunID,
		"THREADS3_WORKSPACE="+in.Workdir,
	)
	payload, _ := json.Marshal(in)
	cmd.Stdin = bytes.NewReader(payload)
	so, se := clip.NewWriter(ioCap), clip.NewWriter(ioCap)
	cmd.Stdout, cmd.Stderr = so, se
	if err := cmd.Start(); err != nil {
		return Outcome{Err: err}
	}
	errCh := make(chan error, 1)
	go func() { errCh <- cmd.Wait() }() // Wait joins cmd's io goroutines
	var err error
	select {
	case err = <-errCh:
	case <-ctx.Done():
		killProcessGroup(cmd) // whole group
		err = <-errCh
		if ctx.Err() == context.DeadlineExceeded {
			out := Outcome{Stdout: so.String(), Stderr: se.String(), Duration: time.Since(start)}
			out.Err = fmt.Errorf("hook timed out after %v", to)
			return out
		}
	}
	out := Outcome{Stdout: so.String(), Stderr: se.String(), Duration: time.Since(start)}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		out.ExitCode = ee.ExitCode()
	} else if err != nil {
		out.Err = err
		return out
	}
	out.Reason = strings.TrimSpace(out.Stderr)
	if event == EventPreToolUse || event == EventUserPromptSubmit {
		switch out.ExitCode {
		case 0:
			var v struct {
				Decision string `json:"decision"`
				Reason   string `json:"reason"`
			}
			if s := strings.TrimSpace(out.Stdout); s != "" &&
				json.Unmarshal([]byte(s), &v) == nil && v.Decision != "" {
				switch v.Decision {
				case "deny":
					out.Decision = DecDeny
				case "ask":
					out.Decision = DecAsk
				}
				out.Reason = v.Reason
			}
		case 2:
			out.Decision = DecDeny
		}
	}
	return out
}

// Match reports whether the glob matcher covers the tool name
// (* and ? wildcards; literal otherwise).
func Match(matcher, name string) bool {
	if matcher == "*" {
		return true
	}
	ok, err := path.Match(matcher, name)
	return err == nil && ok
}

// Trace records one hook execution for hook.ran / hook.error events.
type Trace struct {
	CallID     string `json:"call_id,omitempty"`
	Event      string `json:"event"`
	Matcher    string `json:"matcher"`
	Decision   string `json:"decision,omitempty"`
	ExitCode   int    `json:"exit_code"`
	DurationMS int64  `json:"duration_ms"`
	Output     string `json:"output,omitempty"` // ≤ 1 KiB
	Err        string `json:"error,omitempty"`
}

// TracesEvent is the custom stream payload carrying hook traces.
type TracesEvent struct {
	Traces []Trace `json:"hook_traces"`
}

// Runner evaluates a loaded hook set against a tool call.
type Runner struct {
	pre, post []Hook
	lifecycle map[string][]Hook
}

// NewRunner builds a Runner from a Load result.
func NewRunner(res *Result) *Runner {
	return &Runner{pre: res.ByEvent[EventPreToolUse], post: res.ByEvent[EventPostToolUse],
		lifecycle: map[string][]Hook{
			EventUserPromptSubmit: res.ByEvent[EventUserPromptSubmit],
			EventSessionStart:     res.ByEvent[EventSessionStart],
			EventStop:             res.ByEvent[EventStop],
		}}
}

// Len reports how many hooks are configured.
func (r *Runner) Len() int {
	n := len(r.pre) + len(r.post)
	for _, hs := range r.lifecycle {
		n += len(hs)
	}
	return n
}

// RunEvent runs one lifecycle event's hooks in config order. Matchers
// "" and "*" apply (a tool glob never matches). UserPromptSubmit merges
// decisions like Pre (deny > ask > none); the other events' outcomes are
// informational.
func (r *Runner) RunEvent(ctx context.Context, event string, in Input) PreOutcome {
	var out PreOutcome
	in.Event = event
	for _, h := range r.lifecycle[event] {
		if h.Matcher != "" && h.Matcher != "*" {
			continue
		}
		o := Run(ctx, h, event, in)
		tr := Trace{Event: event, Matcher: h.Matcher,
			ExitCode: o.ExitCode, DurationMS: o.Duration.Milliseconds()}
		if o.Err != nil {
			tr.Err = o.Err.Error()
		} else {
			switch o.Decision {
			case DecDeny:
				tr.Decision = "deny"
			case DecAsk:
				tr.Decision = "ask"
			}
		}
		if s := out1024(o.Stdout + o.Stderr); s != "" {
			tr.Output = s
		}
		out.Traces = append(out.Traces, tr)
		if o.Decision > out.Decision {
			out.Decision, out.Reason = o.Decision, out1024(o.Reason)
		}
	}
	return out
}

// PreOutcome is the merged PreToolUse verdict plus per-hook traces.
type PreOutcome struct {
	Decision Decision
	Reason   string // ≤ 1 KiB
	Traces   []Trace
}

// Pre runs every matching PreToolUse hook in config order and merges —
// strictest decision wins (deny > ask > none).
func (r *Runner) Pre(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir string) PreOutcome {
	var out PreOutcome
	for _, h := range r.pre {
		if !Match(h.Matcher, toolName) {
			continue
		}
		o := Run(ctx, h, EventPreToolUse, Input{
			Event: EventPreToolUse, Tool: toolName, Input: input,
			RunID: runID, TaskID: taskID, Workdir: workdir})
		tr := Trace{Event: EventPreToolUse, Matcher: h.Matcher,
			ExitCode: o.ExitCode, DurationMS: o.Duration.Milliseconds()}
		if o.Err != nil {
			tr.Err = o.Err.Error() // fail-open: no decision, error traced
		} else {
			switch o.Decision {
			case DecDeny:
				tr.Decision = "deny"
			case DecAsk:
				tr.Decision = "ask"
			}
		}
		if s := out1024(o.Stdout + o.Stderr); s != "" {
			tr.Output = s
		}
		out.Traces = append(out.Traces, tr)
		if o.Decision > out.Decision {
			out.Decision = o.Decision
			out.Reason = out1024(o.Reason)
		}
	}
	return out
}

// PostOutcome is the merged PostToolUse result: text to append onto the
// tool result ([hook] <stdout>, ≤ 4 KiB) and whether it forces IsError.
type PostOutcome struct {
	Append  string
	IsError bool
	// Text, when non-nil, is the rewritten full result text (declarative
	// policies redact/truncate); the command Runner never sets it.
	Text   *string
	Traces []Trace
}

// Post runs every matching PostToolUse hook in config order.
func (r *Runner) Post(ctx context.Context, toolName string, input json.RawMessage, runID, taskID, workdir, resText string, isErr bool) PostOutcome {
	var out PostOutcome
	for _, h := range r.post {
		if !Match(h.Matcher, toolName) {
			continue
		}
		o := Run(ctx, h, EventPostToolUse, Input{
			Event: EventPostToolUse, Tool: toolName, Input: input,
			RunID: runID, TaskID: taskID, Workdir: workdir,
			Result: &PostResult{Text: out64k(resText), IsError: isErr}})
		tr := Trace{Event: EventPostToolUse, Matcher: h.Matcher,
			ExitCode: o.ExitCode, DurationMS: o.Duration.Milliseconds()}
		if o.Err != nil {
			tr.Err = o.Err.Error()
			out.Traces = append(out.Traces, tr)
			continue
		}
		switch {
		case o.ExitCode == 0 && strings.TrimSpace(o.Stdout) != "":
			out.Append += "[hook] " + trunc(o.Stdout, 4<<10)
		case o.ExitCode == 2:
			out.Append += "[hook] " + trunc(o.Stderr, 4<<10)
			out.IsError = true
		}
		if s := out1024(o.Stdout + o.Stderr); s != "" {
			tr.Output = s
		}
		out.Traces = append(out.Traces, tr)
	}
	return out
}

func trunc(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
func out64k(s string) string  { return trunc(s, ioCap) }
func out1024(s string) string { return trunc(strings.TrimSpace(s), 1024) }
