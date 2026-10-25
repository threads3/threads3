package coding

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/tool"
)

func compileGrep(pat string) (*regexp.Regexp, error) {
	return regexp.Compile(pat)
}

// --- bash ---------------------------------------------------------------------

type bashTool struct{}

type bashArgs struct {
	Command         string `json:"command"`
	Timeout         int    `json:"timeout"` // seconds
	RunInBackground bool   `json:"run_in_background"`
}

func (bashTool) Spec() tool.Spec {
	return tool.Spec{
		Classify: classifyBash,
		Name:     "bash", Version: "1", Effect: tool.EffectExec,
		// The tool self-bounds at ≤600s; set the runtime bound just above
		// that so a model-requested long timeout is not cut at 120s.
		Timeout: 11 * time.Minute,
		Description: "Run a shell command in the workspace (bash -c). " +
			"Combined output is truncated to 64 KiB; the result includes the exit code. " +
			"With run_in_background the command detaches and returns a process_id " +
			"for bash_output / kill_process.",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"command":{"type":"string"},
				"timeout":{"type":"integer","minimum":1},
				"run_in_background":{"type":"boolean"}
			},
			"required":["command"],
			"additionalProperties":false
		}`),
	}
}

const (
	bashDefaultTimeout = 120 * time.Second
	bashMaxTimeout     = 600 * time.Second
)

func (bashTool) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a bashArgs
	if err := json.Unmarshal(c.Input, &a); err != nil {
		return errf("bad input: %v", err), nil
	}
	if a.Command == "" {
		return errf("empty command"), nil
	}
	if a.RunInBackground {
		if c.Procs == nil {
			return errf("capability_missing: background processes unavailable"), nil
		}
		id, pid, err := c.Procs.Start(ctx, tool.ProcessSpec{
			Command: a.Command, Workdir: c.Workdir, Sandbox: c.Sandbox,
		})
		if err != nil {
			return errf("background start: %v", err), nil
		}
		if w, ok := c.Procs.(tool.StartWaiter); ok {
			exited, code, tail, werr := w.AwaitStarted(ctx, id, 1500*time.Millisecond)
			if werr == nil && exited && code != 0 {
				out := tail
				if len(out) > 4096 {
					out = out[len(out)-4096:]
				}
				return errf("background process exited immediately (exit %d); it is not running. Output:\n%s", code, out), nil
			}
		}
		return text(fmt.Sprintf("started background process %s (pid %d); "+
			"use bash_output to read output and kill_process to stop it", id, pid)), nil
	}
	timeout := time.Duration(a.Timeout) * time.Second
	if timeout <= 0 {
		timeout = bashDefaultTimeout
	}
	if timeout > bashMaxTimeout {
		timeout = bashMaxTimeout
	}
	tctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var cmd *exec.Cmd
	if s := c.Sandbox; s != nil && s.Mode != "" && s.Mode != sandbox.ModeNone {
		impl := s.ImplOrDefault()
		if !impl.Available() {
			return errf("capability_missing: sandbox unavailable"), nil
		}
		var err error
		if cmd, err = impl.Wrap(tctx, *s,
			[]string{"bash", "-c", a.Command}); err != nil {
			return errf("sandbox: %v", err), nil
		}
	} else {
		cmd = exec.CommandContext(tctx, "bash", "-c", a.Command)
	}
	cmd.Dir = c.Workdir
	cmd.SysProcAttr = sysProcAttr()
	out := newStreamWriter(c.CallID, c.Emit)
	defer out.close()
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		return errf("start: %v", err), nil
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	var werr error
	timedOut := false
	select {
	case werr = <-done:
	case <-tctx.Done():
		timedOut = true
		killGroup(cmd)
		werr = <-done
	}
	output := out.String()
	out.close()
	if len(output) > maxOutBytes {
		half := maxOutBytes / 2
		output = runeHead(output, half) +
			fmt.Sprintf("\n... [%d bytes truncated] ...\n", len(output)-maxOutBytes) +
			runeTail(output, half)
	}
	exitCode := 0
	if werr != nil {
		if ee, ok := werr.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			exitCode = -1
		}
	}
	res := text(fmt.Sprintf("%s\n[exit code: %d]", output, exitCode))
	if timedOut {
		return tool.TextResult(fmt.Sprintf("%s\n[timed out after %s]", output, timeout), true), nil
	}
	// Non-zero exit is information for the model, not a tool failure.
	return res, nil
}

// runeHead keeps the first n bytes of s without splitting a rune.
func runeHead(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// runeTail keeps the last n bytes of s without splitting a rune.
func runeTail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	start := len(s) - n
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}
