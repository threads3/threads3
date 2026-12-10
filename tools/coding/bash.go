package coding

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/tool"
)

// --- bash ---------------------------------------------------------------------

type bashTool struct{ cfg ShellConfig }

type bashArgs struct {
	Command         string `json:"command"`
	Timeout         int    `json:"timeout"` // seconds
	RunInBackground bool   `json:"run_in_background"`
	// OutsideSandbox / Justification: classified tool.ClassOutsideSandbox;
	// the engine runs an allowed call without the sandbox.
	OutsideSandbox bool   `json:"outside_sandbox"`
	Justification  string `json:"justification"`
}

var bashSchema = json.RawMessage(`{
			"type":"object",
			"properties":{
				"command":{"type":"string"},
				"timeout":{"type":"integer","minimum":1,"description":"seconds (foreground default 120, max 600; optional lifetime cap for background, max 600)"},
				"run_in_background":{"type":"boolean"},
				"outside_sandbox":{"type":"boolean","description":"run without the sandbox (needs the user's approval); only after a sandbox failure"},
				"justification":{"type":"string","description":"why the command needs to run outside the sandbox"}
			},
			"required":["command"],
			"additionalProperties":false
		}`)

var bashForegroundSchema = json.RawMessage(strings.Replace(string(bashSchema), "\n\t\t\t\t\"run_in_background\":{\"type\":\"boolean\"},", "", 1))

func (b bashTool) Spec() tool.Spec {
	desc := "Run a shell command in the workspace (bash -c). " +
		"Combined output is truncated to 64 KiB; the result includes the exit code. " +
		"Foreground commands are cleaned up as a process group when the shell exits; use run_in_background for servers or watchers. " +
		"With run_in_background the command detaches and returns a process_id " +
		"for bash_output / kill_process; timeout optionally caps its lifetime. " +
		"Commands usually run in a sandbox (writes only inside the workspace; outbound network depends on host policy). " +
		"Secret-looking environment variables such as API keys and tokens are not inherited by the shell. " +
		"Prefer TMPDIR over hard-coded /tmp for temporary files when TMPDIR is set. " +
		"Only when a command failed because of the sandbox (e.g. a package install or git push needing unavailable network), " +
		"retry it with outside_sandbox: true and a one-line justification; the user must approve it."
	schema := bashSchema
	if b.cfg.DisableBackground {
		desc = "Run a shell command in the workspace (bash -c). " +
			"Combined output is truncated to 64 KiB; the result includes the exit code. " +
			"Commands usually run in a sandbox (writes only inside the workspace; outbound network depends on host policy). " +
			"Secret-looking environment variables such as API keys and tokens are not inherited by the shell. " +
			"Prefer TMPDIR over hard-coded /tmp for temporary files when TMPDIR is set. " +
			"Only when a command failed because of the sandbox, retry it with outside_sandbox: true and a one-line justification; the user must approve it."
		schema = bashForegroundSchema
	}
	return tool.Spec{
		Classify: classifyBash,
		Name:     "bash", Version: "1", Effect: tool.EffectExec,
		// The tool self-bounds at ≤600s; set the runtime bound just above
		// that so a model-requested long timeout is not cut at 120s.
		Timeout:     11 * time.Minute,
		Description: desc,
		InputSchema: schema,
	}
}

const (
	bashDefaultTimeout = 120 * time.Second
	bashMaxTimeout     = 600 * time.Second
)

// shellOverridesForCall composes the host-configured environment replacement
// for one invocation. The sandbox-only layer is deliberately selected from the
// tool call rather than from static agent configuration: sandboxedTools adds a
// sandbox spec only after policy approved the exact input, so an approved
// outside_sandbox retry reaches Execute with no spec and naturally receives the
// host-oriented environment again.
func shellOverridesForCall(cfg ShellConfig, sandboxed bool) map[string]string {
	if !sandboxed || len(cfg.SandboxedEnvOverrides) == 0 {
		return cfg.EnvOverrides
	}
	out := make(map[string]string, len(cfg.EnvOverrides)+len(cfg.SandboxedEnvOverrides))
	for name, value := range cfg.EnvOverrides {
		out[name] = value
	}
	for name, value := range cfg.SandboxedEnvOverrides {
		out[name] = value
	}
	return out
}

func (b bashTool) Execute(ctx context.Context, c tool.Call) (tool.Result, error) {
	var a bashArgs
	if err := json.Unmarshal(c.Input, &a); err != nil {
		return errf("bad input: %v", err), nil
	}
	if a.Command == "" {
		return errf("empty command"), nil
	}
	// Compute the subprocess view before branching into foreground/background
	// execution. Both paths must enforce the same boundary: a secret scrub that
	// only applied to foreground commands would be trivially bypassed by
	// run_in_background, while the reverse ordering would make behavior depend
	// on process-manager plumbing rather than the security contract.
	env := ShellEnvironment(b.cfg.EnvPassthrough, shellOverridesForCall(b.cfg, c.Sandbox != nil))
	def, maxT := b.cfg.DefaultTimeout, b.cfg.MaxTimeout
	if def <= 0 {
		def = bashDefaultTimeout
	}
	if maxT <= 0 {
		maxT = max(bashMaxTimeout, def)
	}
	if a.RunInBackground {
		if b.cfg.DisableBackground {
			return errf("background processes unavailable"), nil
		}
		if c.Procs == nil {
			return errf("capability_missing: background processes unavailable"), nil
		}
		var lifetime time.Duration
		if a.Timeout > 0 {
			if int64(a.Timeout) >= int64(maxT/time.Second) {
				lifetime = maxT
			} else {
				lifetime = time.Duration(a.Timeout) * time.Second
			}
		}
		id, pid, err := c.Procs.Start(ctx, tool.ProcessSpec{
			Command: a.Command, Workdir: c.Workdir, Env: env, Sandbox: c.Sandbox, Timeout: lifetime, IdempotencyKey: c.IdempotencyKey,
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
	var timeout time.Duration
	if a.Timeout > 0 {
		if int64(a.Timeout) >= int64(maxT/time.Second) {
			timeout = maxT
		} else {
			timeout = time.Duration(a.Timeout) * time.Second
		}
	}
	if timeout <= 0 {
		timeout = def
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
	// Assign the environment after sandbox wrapping rather than before it: the
	// wrapper command (bwrap or sandbox-exec) is the process exec actually
	// starts, and its child inherits this same scrubbed view. Keeping the
	// assignment here therefore covers sandboxed and trusted-local execution
	// identically without requiring either sandbox backend to understand
	// secret filtering.
	cmd.Env = env
	cmd.SysProcAttr = sysProcAttr()
	// When the shell exits while a child keeps stdout/stderr open, Wait would
	// otherwise block on the copying goroutine instead of reporting the shell's
	// own result. The delay bounds that cleanup path for timeouts and
	// cancellation; output copied during it is still retained.
	cmd.WaitDelay = 2 * time.Second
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
	// A foreground shell is a supervised build/test invocation, not a way to
	// daemonize unnoticed work: once the shell exits, kill any children still
	// in its process group. Servers and watchers belong in run_in_background,
	// where the process manager owns their lifecycle instead.
	killGroup(cmd)
	output := out.String()
	out.close()
	if len(output) > maxOutBytes {
		half := maxOutBytes / 2
		output = clip.Bytes(output, half) +
			fmt.Sprintf("\n... [%d bytes truncated] ...\n", len(output)-maxOutBytes) +
			clip.Tail(output, half)
	}
	exitCode := 0
	if cmd.ProcessState != nil {
		// ProcessState is populated even when Wait additionally reports
		// exec.ErrWaitDelay because a background child held an output pipe.
		exitCode = cmd.ProcessState.ExitCode()
	} else if werr != nil {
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
