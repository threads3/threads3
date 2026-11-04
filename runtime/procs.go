package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/threads3/framework/internal/id"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// maxRunProcs bounds concurrently running background processes per run.
const maxRunProcs = 8

// bashOutputMax bounds one bash_output read.
const bashOutputMax = 32 * 1024

// killGrace is how long kill_process waits after SIGTERM before SIGKILL.
const killGrace = 3 * time.Second

// procManager owns background-process leases: it spawns detached process
// groups (output piped to a log under dir), tracks them in the resources
// table and reaps them on finalize/close/recovery.
type procManager struct {
	e   *Engine
	dir string

	mu   sync.Mutex
	byID map[string]*managedProc
}

type managedProc struct {
	cmd  *exec.Cmd
	done chan struct{}
}

func newProcManager(e *Engine, dir string) *procManager {
	return &procManager{e: e, dir: dir, byID: map[string]*managedProc{}}
}

// procStarter binds a call's run/scope/task to the process manager so
// tool.Call.Procs stays engine-agnostic.
type procStarter struct {
	mgr    *procManager
	scope  string
	runID  string
	taskID string
}

// Start implements tool.ProcessStarter.
func (s procStarter) Start(ctx context.Context, spec tool.ProcessSpec) (string, int, error) {
	return s.mgr.start(ctx, s.scope, s.runID, s.taskID, spec.Sandbox, spec)
}

// AwaitStarted implements tool.StartWaiter.
func (s procStarter) AwaitStarted(ctx context.Context, id string, maxd time.Duration) (bool, int, string, error) {
	return s.mgr.AwaitStarted(ctx, id, maxd)
}

// start spawns the command as a detached process group, registers the
// lease and reaps asynchronously. The 8-running-per-run cap is enforced
// inside the registration transaction.
func (m *procManager) start(ctx context.Context, scope, runID, taskID string, sb *sandbox.Spec, spec tool.ProcessSpec) (string, int, error) {
	if !procSupported {
		return "", 0, schema.Errorf(schema.CodeCapabilityMissing,
			"background processes unsupported on %s", runtime.GOOS)
	}
	procID := id.New("proc")
	if err := os.MkdirAll(m.dir, 0o755); err != nil {
		return "", 0, err
	}
	logPath := filepath.Join(m.dir, procID+".log")
	logf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return "", 0, err
	}

	argv := []string{"bash", "-c", spec.Command}
	var cmd *exec.Cmd
	if sb != nil && sb.Mode != "" && sb.Mode != sandbox.ModeNone {
		cmd, err = sb.ImplOrDefault().Wrap(ctx, *sb, argv)
		if err != nil {
			logf.Close()
			os.Remove(logPath)
			return "", 0, err
		}
	} else {
		cmd = exec.CommandContext(ctx, argv[0], argv[1:]...)
	}
	cmd.Dir = spec.Workdir
	detachProc(cmd) // platform hook: new process group

	// Output flows through Go-managed pipes into the log file; the
	// process never writes the state directory itself.
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		logf.Close()
		os.Remove(logPath)
		return "", 0, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		logf.Close()
		os.Remove(logPath)
		return "", 0, err
	}
	if err := cmd.Start(); err != nil {
		logf.Close()
		os.Remove(logPath)
		return "", 0, err
	}
	// CommandContext kills only the leader on ctx cancel; detach the
	// watchdog so the process genuinely outlives the call.
	cmd.Cancel = func() error { return nil }
	go func() {
		defer logf.Close()
		done := make(chan struct{})
		go func() { _, _ = io.Copy(logf, stdout); close(done) }()
		_, _ = io.Copy(logf, stderr)
		<-done
	}()

	pid := cmd.Process.Pid
	now := m.e.now()
	rec := &store.ResourceRecord{
		Scope: scope, ID: procID, RunID: runID, TaskID: taskID,
		Kind:        store.ResourceProcess,
		PID:         pid,
		PGID:        pid, // Setpgid: the leader is its own group
		StartedAtOS: procStartTime(pid),
		Command:     spec.Command,
		Status:      store.ResourceRunning,
		LogPath:     logPath,
		CreatedAt:   now, UpdatedAt: now,
	}
	mp := &managedProc{cmd: cmd, done: make(chan struct{})}

	err = m.e.transact(context.Background(), func(tx store.Tx) error {
		running, err := tx.Resources().ListByRun(context.Background(), scope, runID,
			[]string{store.ResourceRunning})
		if err != nil {
			return err
		}
		if len(running) >= maxRunProcs {
			return schema.Errorf(schema.CodeInvalidInput,
				"run already has %d background processes", maxRunProcs)
		}
		return tx.Resources().Insert(context.Background(), rec)
	})
	if err != nil {
		killGroup(pid)
		_ = cmd.Wait()
		os.Remove(logPath)
		return "", 0, err
	}

	m.mu.Lock()
	m.byID[procID] = mp
	m.mu.Unlock()

	go m.reapWhenDone(scope, procID, mp)
	return procID, pid, nil
}

// AwaitStarted implements tool.StartWaiter: poll the lease's in-memory
// completion for up to max so callers can fail fast on instant exits.
func (m *procManager) AwaitStarted(ctx context.Context, id string, maxd time.Duration) (bool, int, string, error) {
	m.mu.Lock()
	mp, ok := m.byID[id]
	m.mu.Unlock()
	if !ok {
		return false, -1, "", fmt.Errorf("unknown process %q", id)
	}
	deadline := time.Now().Add(maxd)
	for {
		select {
		case <-mp.done:
			code := -1
			if mp.cmd.ProcessState != nil {
				code = mp.cmd.ProcessState.ExitCode()
			}
			var tail string
			if f, err := os.Open(filepath.Join(m.dir, id+".log")); err == nil {
				data, _ := io.ReadAll(io.LimitReader(f, 1<<20))
				_ = f.Close()
				if len(data) > 4096 {
					data = data[len(data)-4096:]
				}
				tail = string(data)
			}
			return true, code, tail, nil
		case <-ctx.Done():
			return false, -1, "", ctx.Err()
		case <-time.After(80 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return false, -1, "", nil
		}
	}
}

// reapWhenDone waits for process exit and records it.
func (m *procManager) reapWhenDone(scope, procID string, mp *managedProc) {
	_ = mp.cmd.Wait()
	close(mp.done)
	code := -1
	if mp.cmd.ProcessState != nil {
		code = mp.cmd.ProcessState.ExitCode()
	}
	_ = m.e.transact(context.Background(), func(tx store.Tx) error {
		rec, err := tx.Resources().Get(context.Background(), scope, procID)
		if err != nil || rec.Status != store.ResourceRunning {
			return err // already reaped as killed/lost
		}
		rec.Status = store.ResourceExited
		rec.ExitCode = &code
		rec.UpdatedAt = m.e.now()
		return tx.Resources().Update(context.Background(), &rec)
	})
}

// reap performs the post-commit OS-side kill for a lease already marked
// killed inside finalizeTx: SIGTERM, a short grace, then SIGKILL on the
// whole group. Ownership is verified via the recorded OS start time so
// we never kill an unrelated process holding a recycled pid.
func (m *procManager) reap(rec store.ResourceRecord) {
	if rec.PGID <= 0 {
		return
	}
	m.mu.Lock()
	mp := m.byID[rec.ID]
	m.mu.Unlock()
	if mp != nil {
		_ = termGroup(rec.PGID)
		select {
		case <-mp.done:
			return
		case <-time.After(time.Second):
			_ = killGroup(rec.PGID)
			<-mp.done
			return
		}
	}
	// Not tracked in memory: verify ownership before signalling (the pid
	// may have been recycled by an unrelated process).
	if procAlive(rec.PID) && procStartTime(rec.PID) == rec.StartedAtOS {
		_ = termGroup(rec.PGID)
		time.Sleep(200 * time.Millisecond)
		_ = killGroup(rec.PGID)
	}
}

// kill terminates a lease's process group: SIGTERM, killGrace, SIGKILL;
// then marks the lease killed unless it already exited.
func (m *procManager) kill(rec store.ResourceRecord) string {
	if rec.Status != store.ResourceRunning {
		return rec.Status
	}
	m.mu.Lock()
	mp := m.byID[rec.ID]
	m.mu.Unlock()
	if procAlive(rec.PID) {
		_ = termGroup(rec.PGID)
		deadline := time.Now().Add(killGrace)
		for time.Now().Before(deadline) && procAlive(rec.PID) {
			time.Sleep(50 * time.Millisecond)
		}
		if procAlive(rec.PID) {
			_ = killGroup(rec.PGID)
		}
	}
	// Give the reaper a moment to record an honest exit.
	if mp != nil {
		select {
		case <-mp.done:
		case <-time.After(500 * time.Millisecond):
		}
	}
	_ = m.e.transact(context.Background(), func(tx store.Tx) error {
		cur, err := tx.Resources().Get(context.Background(), rec.Scope, rec.ID)
		if err != nil || cur.Status != store.ResourceRunning {
			return err
		}
		cur.Status = store.ResourceKilled
		cur.UpdatedAt = m.e.now()
		return tx.Resources().Update(context.Background(), &cur)
	})
	out := m.lookup(rec.Scope, rec.ID)
	return out.Status
}

// lookup loads the current lease state.
func (m *procManager) lookup(scope, procID string) store.ResourceRecord {
	var rec store.ResourceRecord
	_ = m.e.readTx(context.Background(), func(tx store.Tx) error {
		var err error
		rec, err = tx.Resources().Get(context.Background(), scope, procID)
		return err
	})
	return rec
}

// readOutput returns output bytes after the persisted read cursor and
// advances the cursor inside the same transaction.
func (m *procManager) readOutput(rec store.ResourceRecord, filter *regexp.Regexp) (chunk string, status string, err error) {
	f, err := os.Open(rec.LogPath)
	if err != nil {
		if os.IsNotExist(err) {
			return "", m.statusLine(rec), nil
		}
		return "", "", err
	}
	defer f.Close()
	if _, err := f.Seek(rec.ReadOffset, io.SeekStart); err != nil {
		return "", "", err
	}
	data, err := io.ReadAll(io.LimitReader(f, bashOutputMax+1))
	if err != nil {
		return "", "", err
	}
	truncated := false
	if len(data) > bashOutputMax {
		data = data[:bashOutputMax]
		truncated = true
	}
	newOffset := rec.ReadOffset + int64(len(data))
	if err := m.e.transact(context.Background(), func(tx store.Tx) error {
		cur, gerr := tx.Resources().Get(context.Background(), rec.Scope, rec.ID)
		if gerr != nil {
			return gerr
		}
		if cur.ReadOffset < newOffset {
			cur.ReadOffset = newOffset
			cur.UpdatedAt = m.e.now()
			return tx.Resources().Update(context.Background(), &cur)
		}
		return nil
	}); err != nil {
		return "", "", err
	}
	chunk = string(data)
	if filter != nil {
		var keep []string
		for _, line := range strings.Split(chunk, "\n") {
			if filter.MatchString(line) {
				keep = append(keep, line)
			}
		}
		chunk = strings.Join(keep, "\n")
	}
	if truncated {
		chunk += "\n[... 32 KiB read limit reached; call bash_output again]"
	}
	return chunk, m.statusLine(m.lookup(rec.Scope, rec.ID)), nil
}

// statusLine renders the lease status as the tool result reports it:
// running | exited(code) | killed | lost.
func (m *procManager) statusLine(rec store.ResourceRecord) string {
	switch rec.Status {
	case store.ResourceExited:
		code := -1
		if rec.ExitCode != nil {
			code = *rec.ExitCode
		}
		return fmt.Sprintf("exited(%d)", code)
	case store.ResourceKilled:
		return "killed"
	case store.ResourceLost:
		return "lost"
	default:
		return "running"
	}
}

// shutdown is Engine.Close: mark every still-running lease lost first
// (the async reaper then skips it), then kill the tracked processes —
// their owner is gone for good.
func (m *procManager) shutdown() {
	var running []store.ResourceRecord
	_ = m.e.readTx(context.Background(), func(tx store.Tx) error {
		var err error
		running, err = tx.Resources().ListByStatus(context.Background(), "",
			[]string{store.ResourceRunning})
		return err
	})
	if len(running) > 0 {
		_ = m.e.transact(context.Background(), func(tx store.Tx) error {
			now := m.e.now()
			for i := range running {
				cur, err := tx.Resources().Get(context.Background(),
					running[i].Scope, running[i].ID)
				if err != nil || cur.Status != store.ResourceRunning {
					continue
				}
				cur.Status = store.ResourceLost
				cur.UpdatedAt = now
				if err := tx.Resources().Update(context.Background(), &cur); err != nil {
					return err
				}
			}
			return nil
		})
	}
	m.mu.Lock()
	procs := make([]*managedProc, 0, len(m.byID))
	for _, mp := range m.byID {
		procs = append(procs, mp)
	}
	m.mu.Unlock()
	for _, mp := range procs {
		if mp.cmd.Process != nil {
			_ = killGroup(mp.cmd.Process.Pid)
		}
	}
	// Reap waiters so their Wait calls release zombies.
	for _, mp := range procs {
		select {
		case <-mp.done:
		case <-time.After(time.Second):
		}
	}
}

// recoverLeases reconciles leases left running by a dead owner: for
// every lease whose run is non-terminal and owned by an old epoch, prove
// ownership (kill(pid,0) + matching ps lstart) and kill the group, else
// mark lost. We never kill a process we cannot prove is ours.
func (m *procManager) recoverLeases(ctx context.Context) { m.recoverLeasesExcept(ctx, nil) }

// recoverLeasesExcept is recoverLeases leaving alone the leases of runs
// owned by other live engines (multi-instance).
func (m *procManager) recoverLeasesExcept(ctx context.Context, live []int64) {
	var stale []store.ResourceRecord
	_ = m.e.readTx(ctx, func(tx store.Tx) error {
		recs, err := tx.Resources().ListByStatus(ctx, "",
			[]string{store.ResourceRunning})
		if err != nil {
			return err
		}
		for _, rec := range recs {
			run, err := tx.Runs().Get(ctx, rec.Scope, rec.RunID)
			if err != nil || store.TerminalRun(run.Status) ||
				run.OwnerEpoch == m.e.epoch || ownedByLive(run, live) {
				continue // terminal run, or owned by a live engine
			}
			stale = append(stale, rec)
		}
		return nil
	})
	for _, rec := range stale {
		status := store.ResourceLost
		if rec.PID > 0 && procAlive(rec.PID) &&
			rec.StartedAtOS != "" && procStartTime(rec.PID) == rec.StartedAtOS {
			// Proven ours: reap the whole group.
			_ = killGroup(rec.PGID)
			status = store.ResourceKilled
		}
		_ = m.e.transact(context.Background(), func(tx store.Tx) error {
			cur, err := tx.Resources().Get(context.Background(), rec.Scope, rec.ID)
			if err != nil || cur.Status != store.ResourceRunning {
				return err
			}
			cur.Status = status
			cur.UpdatedAt = m.e.now()
			return tx.Resources().Update(context.Background(), &cur)
		})
	}
}

// --- tools ------------------------------------------------------------------

// bashOutputTool reads new output of a run's background process.
func (e *Engine) bashOutputTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "bash_output", Version: "1",
		Effect:     tool.EffectReadOnly,
		Idempotent: true,
		Description: "Read output produced by a background bash process " +
			"since the previous read (filter is an optional regex).",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"process_id":{"type":"string"},
				"filter":{"type":"string"}
			},
			"required":["process_id"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			ProcessID string `json:"process_id"`
			Filter    string `json:"filter"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		var filter *regexp.Regexp
		if a.Filter != "" {
			re, err := regexp.Compile(a.Filter)
			if err != nil {
				return tool.TextResult("bad filter: "+err.Error(), true), nil
			}
			filter = re
		}
		rec := e.procs.lookup(c.Scope, a.ProcessID)
		if rec.ID == "" || rec.RunID != c.RunID {
			return tool.TextResult(
				fmt.Sprintf("no such process %q", a.ProcessID), true), nil
		}
		chunk, status, err := e.procs.readOutput(rec, filter)
		if err != nil {
			return tool.TextResult("read output: "+err.Error(), true), nil
		}
		return tool.TextResult(fmt.Sprintf("[%s status=%s]\n%s",
			a.ProcessID, status, chunk), false), nil
	})
}

// killProcessTool terminates a run's background process: SIGTERM, grace,
// SIGKILL on the whole group.
func (e *Engine) killProcessTool() tool.Tool {
	return tool.Func(tool.Spec{
		Name: "kill_process", Version: "1",
		Effect: tool.EffectExec,
		Description: "Terminate a background bash process " +
			"(SIGTERM, then SIGKILL on the process group after 3s).",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{"process_id":{"type":"string"}},
			"required":["process_id"],
			"additionalProperties":false
		}`),
	}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var a struct {
			ProcessID string `json:"process_id"`
		}
		if err := json.Unmarshal(c.Input, &a); err != nil {
			return tool.TextResult("bad input: "+err.Error(), true), nil
		}
		rec := e.procs.lookup(c.Scope, a.ProcessID)
		if rec.ID == "" || rec.RunID != c.RunID {
			return tool.TextResult(
				fmt.Sprintf("no such process %q", a.ProcessID), true), nil
		}
		e.procs.kill(rec)
		return tool.TextResult(fmt.Sprintf("%s: %s", a.ProcessID,
			e.procs.statusLine(e.procs.lookup(c.Scope, a.ProcessID))), false), nil
	})
}
