package coding

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/internal/secretflow"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/vault"
)

// Process states recorded in the manager's metadata. They are intentionally
// plain strings in the private on-disk format so old state files remain
// readable when the manager implementation evolves.
const (
	processStarting = "starting"
	processRunning  = "running"
	processExited   = "exited"
	processKilled   = "killed"
	processTimedOut = "timed_out"
	processLost     = "lost"
)

const (
	maxRunProcesses  = 8
	bashOutputMax    = 32 * 1024
	processLogMax    = 8 * 1024 * 1024
	processKillGrace = 3 * time.Second
)

// ProcessManager owns local background shell processes for one coding-agent
// environment. Processes run in their own process groups, write through a
// parent-owned pipe into logs under dir, and are killed when the manager is
// closed. Metadata is persisted so a later manager can clean up children left
// behind by a crashed owner without trusting a reused pid.
//
// The manager is deliberately local and in-memory for live handles: it does
// not adopt processes owned by another live agent process. Persistent shell
// sessions and PTYs are separate future capabilities.
type ProcessManager struct {
	dir        string
	ownerPID   int
	ownerStart string

	// startMu serializes lease creation so the per-run cap check and the
	// metadata registration are atomic within this agent process. mu then
	// protects the live-handle map and individual metadata updates.
	startMu sync.Mutex
	mu      sync.Mutex
	procs   map[string]*managedProcess
	closed  bool
}

type managedProcess struct {
	cmd        *exec.Cmd
	done       chan struct{}
	outputDone chan struct{}
}

type processRead struct {
	Start     int64  `json:"start"`
	End       int64  `json:"end"`
	Status    string `json:"status"`
	Filter    string `json:"filter,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
}

type processMeta struct {
	ID         string                 `json:"id"`
	RunID      string                 `json:"run_id"`
	OwnerPID   int                    `json:"owner_pid"`
	OwnerStart string                 `json:"owner_start"`
	PID        int                    `json:"pid"`
	PGID       int                    `json:"pgid"`
	StartToken string                 `json:"start_token"`
	Command    string                 `json:"command"`
	StartKey   string                 `json:"start_key,omitempty"`
	Status     string                 `json:"status"`
	ExitCode   *int                   `json:"exit_code,omitempty"`
	ReadOffset int64                  `json:"read_offset"`
	Reads      map[string]processRead `json:"reads,omitempty"`
}

// BackgroundProcessesSupported reports whether this platform has the
// process-group and ownership probes required for safe managed background
// execution. Hosts on unsupported platforms should keep bash foreground-only.
func BackgroundProcessesSupported() bool {
	return processesSupported
}

// CountActiveProcesses conservatively counts managed background-process leases
// that may still write to their workspace. It is a read-only safety projection
// for destructive host operations such as checkpoint rollback: no lease or
// process is adopted, killed or marked lost by calling it.
//
// The count is intentionally fail-closed rather than merely a count of pids
// known to be alive at one instant. A starting lease is counted even before
// exec has assigned a pid because the reservation already means execution can
// begin. A running lease remains counted while its exact shell leader is
// alive, while any non-zombie member of its process group remains, or while
// its owning agent process is still alive and may merely not have published
// the terminal reaping update yet. A lost lease is outcome-uncertain rather
// than terminal: it still counts while its leader or process group may be
// alive, but does not block forever once both are gone. Conversely, a running
// lease whose owner, leader and group are all gone does not block forever on
// stale metadata.
//
// Leases are written by atomic rename, so the scan does not take the manager
// lock or create the lease directory. Malformed lease metadata is an error:
// a destructive caller cannot use an unreadable lease as proof that no
// background process exists. Unsupported platforms have no managed background
// processes and therefore report zero.
func CountActiveProcesses(dir string) (int, error) {
	if !processesSupported {
		return 0, nil
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	active := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return 0, fmt.Errorf("read process lease %q: %w", entry.Name(), err)
		}
		var meta processMeta
		if err := json.Unmarshal(data, &meta); err != nil {
			return 0, fmt.Errorf("corrupt process lease %q: %w", entry.Name(), err)
		}
		if !validProcessID.MatchString(meta.ID) || meta.ID+".json" != entry.Name() {
			return 0, fmt.Errorf("corrupt process lease %q", entry.Name())
		}
		switch meta.Status {
		case processStarting:
			// The lease reservation happens before exec. Until a manager either
			// publishes a terminal state or proves the reservation dead, rollback
			// must assume the command can still start and write. This includes the
			// narrow crash window after exec but before the running metadata update.
			active++
		case processRunning:
			if meta.PID <= 0 || meta.PGID <= 0 || meta.StartToken == "" || meta.OwnerPID <= 0 || meta.OwnerStart == "" {
				// A running lease missing its ownership or process-group proof cannot
				// be ruled out by probing. Treat it as active rather than accidentally
				// interpreting incomplete metadata as proof that execution finished.
				active++
			} else if processLive(meta.PID, meta.StartToken) || processGroupAlive(meta.PGID) || processLive(meta.OwnerPID, meta.OwnerStart) {
				active++
			}
		case processLost:
			// Lost is not proof of termination: crash recovery uses it when the
			// owner disappeared before the manager could verify or clean up the
			// process group. In particular the shell leader may already have exited
			// while workers in the same group continue writing. A lease without a
			// process-group id is even less certain because it includes the crash
			// window after exec but before the running metadata update.
			if meta.PGID <= 0 || processLive(meta.PID, meta.StartToken) || processGroupAlive(meta.PGID) {
				active++
			}
		case processExited, processKilled, processTimedOut:
			// These are the terminal states written by the current manager after
			// process-group accounting or an ownership-verified cleanup decision.
		default:
			// A downgraded host can encounter a lifecycle state introduced by a
			// newer manager. Unknown states are counted because only the states
			// above are known proofs that the process can no longer write.
			active++
		}
	}
	return active, nil
}

// cappedLogWriter keeps a background log append-only and bounded. Once the
// cap is reached it discards new bytes while still consuming the pipe, so a
// verbose child cannot block forever or fill the session disk. The terminal
// marker itself is part of the log, making the loss visible through
// bash_output rather than silently dropping output.
type cappedLogWriter struct {
	f         *os.File
	written   int64
	truncated bool
}

func (w *cappedLogWriter) Write(p []byte) (int, error) {
	dropped := false
	if w.written < processLogMax {
		remaining := processLogMax - w.written
		n := int64(len(p))
		if n > remaining {
			n = remaining
			dropped = true
		}
		if n > 0 {
			written, err := w.f.Write(p[:n])
			w.written += int64(written)
			if err != nil {
				return written, err
			}
		}
	} else if len(p) > 0 {
		dropped = true
	}
	if dropped && !w.truncated {
		w.truncated = true
		_, _ = w.f.WriteString("\n[... background log truncated at 8 MiB ...]\n")
	}
	// Report the full input as consumed: the copier must continue draining the
	// pipe even though bytes past the cap are intentionally absent from the log.
	return len(p), nil
}

func redactionTexts(refs []vault.Reference) []string {
	var out []string
	for _, ref := range refs {
		if ref.Value == "" {
			continue
		}
		out = append(out, ref.Value)
		if raw, err := json.Marshal(ref.Value); err == nil && len(raw) >= 2 {
			if escaped := string(raw[1 : len(raw)-1]); escaped != ref.Value {
				out = append(out, escaped)
			}
		}
	}
	return out
}

// redactingWriter removes exact resolved secret values before output reaches
// the persistent log. It holds back longestSecret-1 bytes so a secret split
// across arbitrary pipe reads is still matched as one byte string. Only the
// in-memory tail is ever plaintext; Flush is called at EOF to write that tail
// after redaction.
type redactingWriter struct {
	downstream io.Writer
	refs       []vault.Reference
	texts      []string
	hold       int
	pending    []byte
}

func newRedactingWriter(downstream io.Writer, refs []vault.Reference) *redactingWriter {
	// vault.RedactString matches both the exact secret and its JSON string
	// escaping. Crossing detection must use the same alphabet: output commonly
	// contains the escaped form inside a JSON log line even though the raw secret
	// never appears contiguously.
	texts := redactionTexts(refs)
	longest := 0
	for _, text := range texts {
		if len(text) > longest {
			longest = len(text)
		}
	}
	hold := longest - 1
	if hold < 0 {
		hold = 0
	}
	return &redactingWriter{downstream: downstream, refs: refs, texts: texts, hold: hold}
}

func (w *redactingWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.pending = append(w.pending, p...)
	flushLen := len(w.pending) - w.hold
	if flushLen <= 0 {
		return len(p), nil
	}
	// A secret may start in the bytes we are about to flush and end in the
	// held-over tail. Move the flush boundary back to the earliest such start;
	// otherwise the first part of the secret would already be persistent before
	// its remainder arrived. The holdback is longestSecret-1, so every complete
	// occurrence crossing that maximum boundary is visible in pending here.
	flushLen = w.uncrossedBoundary(flushLen)
	if flushLen <= 0 {
		return len(p), nil
	}
	if err := w.writeRedacted(w.pending[:flushLen]); err != nil {
		return 0, err
	}
	w.pending = append([]byte(nil), w.pending[flushLen:]...)
	return len(p), nil
}

func (w *redactingWriter) uncrossedBoundary(boundary int) int {
	pending := string(w.pending)
	// Moving the cut earlier can expose a longer occurrence that did not cross
	// the original cut but now crosses the revised one. Iterate to the fixed
	// point so no flushed byte can be the prefix of a split secret.
	for {
		revised := boundary
		for start := 0; start < revised; start++ {
			for _, secret := range w.texts {
				end := start + len(secret)
				if secret != "" && end > revised && end <= len(pending) && strings.HasPrefix(pending[start:], secret) {
					revised = start
				}
			}
		}
		if revised == boundary {
			return boundary
		}
		boundary = revised
	}
}

func (w *redactingWriter) Flush() error {
	if len(w.pending) == 0 {
		return nil
	}
	pending := w.pending
	w.pending = nil
	return w.writeRedacted(pending)
}

func (w *redactingWriter) writeRedacted(chunk []byte) error {
	redacted := vault.RedactString(string(chunk), w.refs)
	return writeStringAll(w.downstream, redacted)
}

func writeStringAll(w io.Writer, s string) error {
	for len(s) != 0 {
		n, err := w.Write([]byte(s))
		s = s[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// NewProcessManager creates or opens the process state directory. Running
// leases whose owner process is gone are reconciled immediately: a child is
// killed only when both its pid and OS start token still match the lease,
// otherwise it is marked lost rather than risking a recycled pid.
func NewProcessManager(dir string) (*ProcessManager, error) {
	if dir == "" {
		return nil, errors.New("process manager directory is empty")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	m := &ProcessManager{
		dir:        dir,
		ownerPID:   os.Getpid(),
		ownerStart: processStartToken(os.Getpid()),
		procs:      map[string]*managedProcess{},
	}
	if err := m.withLeaseLock(func() error {
		metas, err := m.loadMetas()
		if err != nil {
			return err
		}
		for _, meta := range metas {
			if meta.Status != processStarting && meta.Status != processRunning {
				continue
			}
			if sameProcess(meta.OwnerPID, meta.OwnerStart, m.ownerPID, m.ownerStart) || processLive(meta.OwnerPID, meta.OwnerStart) {
				// A live owner still has the in-memory handle and remains
				// responsible for cleanup. This covers concurrent agents sharing
				// one project state directory.
				continue
			}
			wasStarting := meta.Status == processStarting
			meta.Status = processLost
			// A pre-exec reservation has no pid to verify or signal. Marking it
			// lost still reconciles the lease and prevents an idempotent retry
			// from silently repeating work whose outcome is unknown.
			if !wasStarting && terminateVerifiedOrphan(&meta, 100*time.Millisecond) == orphanCleanupComplete {
				meta.Status = processKilled
			}
			if err := m.saveMetaLocked(&meta); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return m, nil
}

// withLeaseLock serializes metadata read-modify-write sections across agent
// processes sharing this directory. Callers either already hold mu or no manager
// mutex at all, and never acquire another manager mutex while the file lock is
// held; that one-way nesting avoids lock-order inversion.
func (m *ProcessManager) withLeaseLock(fn func() error) error {
	unlock, err := lockProcessMetadata(filepath.Join(m.dir, "leases.lock"))
	if err != nil {
		return err
	}
	defer unlock()
	return fn()
}

// updateMetaLocked atomically reloads, mutates and republishes one lease. The
// reload inside the lock is essential: another terminal may have committed a
// lifecycle transition while this manager was preparing a cursor update.
func (m *ProcessManager) updateMetaLocked(procID string, update func(*processMeta) error) error {
	return m.withLeaseLock(func() error {
		meta, err := m.loadMetaLocked(procID)
		if err != nil {
			return err
		}
		if err := update(meta); err != nil {
			return err
		}
		return m.saveMetaLocked(meta)
	})
}

func sameProcess(pid1 int, token1 string, pid2 int, token2 string) bool {
	return pid1 == pid2 && token1 != "" && token1 == token2
}

func processLive(pid int, token string) bool {
	return pid > 0 && token != "" && processAlive(pid) && processStartToken(pid) == token
}

// Starter binds the manager to one durable run/thread. The returned object
// implements both tool.ProcessStarter and tool.StartWaiter.
func (m *ProcessManager) Starter(runID string) tool.ProcessStarter {
	return processStarter{manager: m, runID: runID}
}

type processStarter struct {
	manager *ProcessManager
	runID   string
}

func (s processStarter) Start(ctx context.Context, spec tool.ProcessSpec) (string, int, error) {
	return s.manager.start(ctx, s.runID, spec)
}

func (s processStarter) AwaitStarted(ctx context.Context, id string, max time.Duration) (bool, int, string, error) {
	return s.manager.awaitStarted(ctx, id, max)
}

func (m *ProcessManager) start(ctx context.Context, runID string, spec tool.ProcessSpec) (string, int, error) {
	if !processesSupported {
		return "", 0, errors.New("background processes unsupported on this platform")
	}
	m.startMu.Lock()
	defer m.startMu.Unlock()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return "", 0, errors.New("process manager is closed")
	}
	m.mu.Unlock()

	// Capture the execution-boundary secret references before Start returns.
	// Output is copied asynchronously long after the durable tool call finishes,
	// but the persistent log must obey the same exact-value redaction boundary as
	// the memoized tool result.
	secretRefs := secretflow.References(ctx)

	// Reserve the lease before execing anything. If the owner crashes after the
	// child is created, a later manager can at least reconcile the lease as lost
	// and an idempotent retry can refuse to repeat work whose outcome is unknown.
	// The scan and reservation share the cross-process lease lock, so concurrent
	// terminals cannot both pass the per-run cap or reuse one start key.
	var procID, logPath string
	var logf *os.File
	var existing *processMeta
	reserveErr := m.withLeaseLock(func() error {
		metas, err := m.loadMetas()
		if err != nil {
			return err
		}
		if spec.IdempotencyKey != "" {
			for _, meta := range metas {
				if meta.StartKey == spec.IdempotencyKey {
					if meta.RunID != runID {
						return fmt.Errorf("process idempotency key %q belongs to another run", spec.IdempotencyKey)
					}
					cp := meta
					existing = &cp
					return nil
				}
			}
		}
		running := 0
		for _, meta := range metas {
			if meta.RunID == runID && (meta.Status == processStarting || meta.Status == processRunning) {
				running++
			}
		}
		if running >= maxRunProcesses {
			return fmt.Errorf("run already has %d background processes", maxRunProcesses)
		}

		procID = id.New("proc")
		logPath = filepath.Join(m.dir, procID+".log")
		logf, err = os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		initial := &processMeta{
			ID: procID, RunID: runID,
			OwnerPID: m.ownerPID, OwnerStart: m.ownerStart,
			Command:  vault.RedactString(spec.Command, secretRefs),
			StartKey: spec.IdempotencyKey, Status: processStarting,
			Reads: map[string]processRead{},
		}
		if err := m.saveMetaLocked(initial); err != nil {
			_ = logf.Close()
			_ = os.Remove(logPath)
			return err
		}
		return nil
	})
	if reserveErr != nil {
		return "", 0, reserveErr
	}
	if existing != nil {
		if existing.PID <= 0 {
			return "", 0, fmt.Errorf("process start %q outcome is unknown; inspect lease %s before rerunning", spec.IdempotencyKey, existing.ID)
		}
		return existing.ID, existing.PID, nil
	}

	cleanupUnstarted := func(err error) (string, int, error) {
		_ = logf.Close()
		_ = os.Remove(logPath)
		_ = os.Remove(filepath.Join(m.dir, procID+".json"))
		return "", 0, err
	}
	argv := []string{"bash", "-c", spec.Command}
	var cmd *exec.Cmd
	var err error
	if spec.Sandbox != nil && spec.Sandbox.Mode != "" && spec.Sandbox.Mode != sandbox.ModeNone {
		impl := spec.Sandbox.ImplOrDefault()
		if !impl.Available() {
			return cleanupUnstarted(errors.New("capability_missing: sandbox unavailable"))
		}
		cmd, err = impl.Wrap(ctx, *spec.Sandbox, argv)
		if err != nil {
			return cleanupUnstarted(err)
		}
	} else {
		cmd = exec.CommandContext(ctx, argv[0], argv[1:]...)
	}
	// A background command must not die merely because the foreground tool
	// call's context is canceled after the lease was created. Timeout and
	// cleanup are manager operations rather than exec.CommandContext's kill.
	cmd.Cancel = func() error { return nil }
	cmd.Dir = spec.Workdir
	// A nil environment keeps the historical inheritance behavior for direct
	// ProcessManager users. The bash tool passes a non-nil scrubbed slice, and
	// copying it here prevents a caller-owned slice mutation after Start from
	// changing the security boundary of an already configured process.
	if spec.Env != nil {
		// Start from an explicitly empty slice rather than nil. In Go,
		// append(nil) with zero elements still returns nil, which exec.Cmd
		// interprets as "inherit the parent environment" and would silently
		// negate a caller's deliberate empty environment.
		cmd.Env = append([]string{}, spec.Env...)
	}
	detachProcess(cmd)

	outr, outw, err := os.Pipe()
	if err != nil {
		return cleanupUnstarted(err)
	}
	// stdout and stderr share one parent-owned pipe, preserving their relative
	// order while keeping the state-directory log file outside the sandboxed
	// child's writable filesystem view.
	cmd.Stdout = outw
	cmd.Stderr = outw
	if err := cmd.Start(); err != nil {
		_ = outr.Close()
		_ = outw.Close()
		return cleanupUnstarted(err)
	}
	// The parent must close its write end or the copy goroutine would never
	// see EOF. Descendants that inherited the child's end can keep appending;
	// killing the process group closes that end as well.
	_ = outw.Close()
	outputDone := make(chan struct{})
	go func() {
		logWriter := newRedactingWriter(&cappedLogWriter{f: logf}, secretRefs)
		_, _ = io.Copy(logWriter, outr)
		_ = logWriter.Flush()
		_ = outr.Close()
		_ = logf.Close()
		close(outputDone)
	}()

	pid := cmd.Process.Pid
	m.mu.Lock()
	err = m.updateMetaLocked(procID, func(meta *processMeta) error {
		meta.PID = pid
		meta.PGID = pid
		meta.StartToken = processStartToken(pid)
		meta.Status = processRunning
		return nil
	})
	if err == nil {
		mp := &managedProcess{cmd: cmd, done: make(chan struct{}), outputDone: outputDone}
		m.procs[procID] = mp
		go m.reap(procID, mp)
		if spec.Timeout > 0 {
			timer := time.AfterFunc(spec.Timeout, func() { m.timeoutProcess(procID, mp) })
			go func() {
				<-mp.done
				timer.Stop()
			}()
		}
	}
	m.mu.Unlock()
	if err != nil {
		_ = signalKillGroup(pid)
		_ = cmd.Wait()
		return "", 0, err
	}
	return procID, pid, nil
}

func (m *ProcessManager) awaitStarted(ctx context.Context, procID string, maxWait time.Duration) (bool, int, string, error) {
	m.mu.Lock()
	mp, ok := m.procs[procID]
	m.mu.Unlock()
	if !ok {
		meta, err := m.loadMeta(procID)
		if err != nil {
			return false, -1, "", fmt.Errorf("unknown process %q", procID)
		}
		if meta.Status != processRunning {
			code := -1
			if meta.ExitCode != nil {
				code = *meta.ExitCode
			}
			return true, code, m.logTail(procID, 4096), nil
		}
		return false, -1, "", fmt.Errorf("process %q is owned by another agent process", procID)
	}
	deadline := time.NewTimer(maxWait)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-mp.done:
			code := -1
			if mp.cmd.ProcessState != nil {
				code = mp.cmd.ProcessState.ExitCode()
			}
			return true, code, m.logTail(procID, 4096), nil
		case <-ctx.Done():
			return false, -1, "", ctx.Err()
		case <-deadline.C:
			return false, -1, "", nil
		case <-tick.C:
		}
	}
}

func (m *ProcessManager) reap(procID string, mp *managedProcess) {
	_ = mp.cmd.Wait()
	code := -1
	if mp.cmd.ProcessState != nil {
		code = mp.cmd.ProcessState.ExitCode()
	}
	// bash returns as soon as the foreground shell exits, but a command such as
	// "sleep 30 &" leaves a worker in the same process group. The lease is still
	// running until that group is empty; otherwise timeout, kill_process and
	// Close would all treat a live worker as already cleaned up. Poll the group
	// rather than the leader pid because only the leader is waitable here.
	for mp.cmd.Process != nil && processGroupAlive(mp.cmd.Process.Pid) {
		time.Sleep(50 * time.Millisecond)
	}
	// Give the parent-owned output copier a short chance to drain bytes the
	// process group wrote before exiting. A descriptor accidentally inherited
	// outside the group must not delay process-state accounting forever; later
	// output still appends to the bounded log until the copier reaches EOF.
	select {
	case <-mp.outputDone:
	case <-time.After(500 * time.Millisecond):
	}
	m.mu.Lock()
	_ = m.updateMetaLocked(procID, func(meta *processMeta) error {
		if meta.Status == processRunning {
			meta.Status = processExited
			meta.ExitCode = &code
		}
		return nil
	})
	m.mu.Unlock()
	close(mp.done)
}

func (m *ProcessManager) timeoutProcess(procID string, mp *managedProcess) {
	if m.terminate(mp, processKillGrace) {
		m.mu.Lock()
		_ = m.updateMetaLocked(procID, func(meta *processMeta) error {
			if meta.Status == processRunning || meta.Status == processExited {
				meta.Status = processTimedOut
				meta.ExitCode = nil
			}
			return nil
		})
		m.mu.Unlock()
	}
}

// terminate stops a live process group gracefully and then forcibly. It
// reports whether the process was still live enough that a kill-like state is
// meaningful; an already exited process is left with its honest exit status.
func (m *ProcessManager) terminate(mp *managedProcess, grace time.Duration) bool {
	select {
	case <-mp.done:
		return false
	default:
	}
	if mp.cmd.Process == nil {
		return false
	}
	_ = signalTermGroup(mp.cmd.Process.Pid)
	timer := time.NewTimer(grace)
	select {
	case <-mp.done:
		timer.Stop()
		return true
	case <-timer.C:
	}
	_ = signalKillGroup(mp.cmd.Process.Pid)
	select {
	case <-mp.done:
	case <-time.After(time.Second):
	}
	return true
}

// Close terminates every process owned by this manager. It is idempotent and
// deliberately does not touch running leases owned by other live local agent
// processes.
func (m *ProcessManager) Close() error {
	// Wait for any in-flight start to finish registering its process. Without
	// this serialization Close could scan the live-handle map in the small gap
	// after exec but before registration and report success too early.
	m.startMu.Lock()
	defer m.startMu.Unlock()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	owned := make(map[string]*managedProcess, len(m.procs))
	for procID, mp := range m.procs {
		owned[procID] = mp
	}
	m.mu.Unlock()
	// Terminate leases concurrently: a process ignoring SIGTERM costs the full
	// grace period, and serial cleanup would multiply that delay by the number
	// of running build/test processes when the interactive agent exits.
	var wg sync.WaitGroup
	for procID, mp := range owned {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !m.terminate(mp, processKillGrace) {
				return
			}
			m.mu.Lock()
			_ = m.updateMetaLocked(procID, func(meta *processMeta) error {
				if meta.Status == processRunning || meta.Status == processExited {
					meta.Status = processKilled
					meta.ExitCode = nil
				}
				return nil
			})
			m.mu.Unlock()
		}()
	}
	wg.Wait()
	return nil
}

type orphanKillOutcome int

const (
	orphanNotVerified orphanKillOutcome = iota
	orphanCleanupComplete
	orphanCleanupUncertain
)

// terminateVerifiedOrphan best-effort terminates a process group whose owner
// handle is absent. The initial pid+start-token probe anchors ownership. The
// later SIGKILL is safe only while that same leader is still alive: a live
// leader means the group never emptied, so its id could not have been recycled.
// Once the leader has exited, surviving group members are left alone and the
// caller must fail closed rather than signal a possibly recycled group id.
func terminateVerifiedOrphan(meta *processMeta, grace time.Duration) orphanKillOutcome {
	if !processLive(meta.PID, meta.StartToken) {
		return orphanNotVerified
	}
	_ = signalTermGroup(meta.PGID)
	time.Sleep(grace)
	if !processGroupAlive(meta.PGID) {
		return orphanCleanupComplete
	}
	if !processLive(meta.PID, meta.StartToken) {
		return orphanCleanupUncertain
	}
	_ = signalKillGroup(meta.PGID)
	return orphanCleanupComplete
}

func (m *ProcessManager) killProcess(procID, runID string) (string, error) {
	meta, err := m.loadMeta(procID)
	if err != nil {
		return "", err
	}
	if meta.RunID != runID {
		return "", fmt.Errorf("no such process %q", procID)
	}
	if meta.Status != processRunning {
		return processStatusLine(meta), nil
	}
	m.mu.Lock()
	mp := m.procs[procID]
	m.mu.Unlock()
	changed := false
	orphanUncertain := false
	if mp != nil {
		changed = m.terminate(mp, processKillGrace)
	} else {
		switch terminateVerifiedOrphan(meta, 200*time.Millisecond) {
		case orphanCleanupComplete:
			changed = true
		case orphanCleanupUncertain:
			orphanUncertain = true
		}
	}
	if changed || orphanUncertain {
		m.mu.Lock()
		_ = m.updateMetaLocked(procID, func(cur *processMeta) error {
			if cur.Status == processRunning || cur.Status == processExited {
				if orphanUncertain {
					cur.Status = processLost
				} else {
					cur.Status = processKilled
				}
				cur.ExitCode = nil
			}
			return nil
		})
		m.mu.Unlock()
	}
	if orphanUncertain {
		return "", fmt.Errorf("process %q survived after its shell leader exited; refusing to signal a possibly recycled process group", procID)
	}
	cur, err := m.loadMeta(procID)
	if err != nil {
		return "", err
	}
	return processStatusLine(cur), nil
}

func processStatusLine(meta *processMeta) string {
	switch meta.Status {
	case processExited:
		code := -1
		if meta.ExitCode != nil {
			code = *meta.ExitCode
		}
		return fmt.Sprintf("exited(%d)", code)
	case processKilled:
		return "killed"
	case processTimedOut:
		return "timed_out"
	case processLost:
		return "lost"
	default:
		return "running"
	}
}

func (m *ProcessManager) readOutput(procID, runID, readKey, filter string) (string, string, error) {
	var filterRE *regexp.Regexp
	if filter != "" {
		re, err := regexp.Compile(filter)
		if err != nil {
			return "", "", fmt.Errorf("bad filter: %v", err)
		}
		filterRE = re
	}
	var start, end int64
	truncated := false
	var status string
	m.mu.Lock()
	lockErr := m.withLeaseLock(func() error {
		meta, err := m.loadMetaLocked(procID)
		if err != nil {
			return err
		}
		if meta.RunID != runID {
			return fmt.Errorf("no such process %q", procID)
		}
		status = processStatusLine(meta)
		if prior, ok := meta.Reads[readKey]; ok && readKey != "" {
			// A durable tool effect can be retried after a crash before its result
			// commits. Replaying the recorded byte range makes that retry return
			// the same output instead of advancing the cursor a second time.
			start, end, status, filter, truncated = prior.Start, prior.End, prior.Status, prior.Filter, prior.Truncated
			if filter != "" {
				filterRE = regexp.MustCompile(filter)
			} else {
				filterRE = nil
			}
			return nil
		}

		start = meta.ReadOffset
		st, statErr := os.Stat(filepath.Join(m.dir, procID+".log"))
		if statErr != nil {
			return statErr
		}
		end = min(st.Size(), start+bashOutputMax)
		truncated = st.Size() > start+bashOutputMax
		if end < start {
			end = start
		}
		if filterRE != nil {
			data, readErr := m.readLogRange(procID, start, end)
			if readErr != nil {
				return readErr
			}
			commitEnd := end
			if status == "running" && len(data) != 0 && data[len(data)-1] != '\n' {
				// While the producer is running, the final bytes may be only part
				// of a line. Committing them would make a later fragment impossible
				// to match as one line. Hold the partial trailing line unless it
				// already exceeds the read cap.
				if nl := bytes.LastIndexByte(data, '\n'); nl >= 0 {
					commitEnd = start + int64(nl) + 1
				} else if end-start < bashOutputMax {
					commitEnd = start
				}
			}
			if commitEnd < end {
				end = commitEnd
				truncated = true
			}
		}
		meta.ReadOffset = end
		if meta.Reads == nil {
			meta.Reads = map[string]processRead{}
		}
		if readKey != "" {
			meta.Reads[readKey] = processRead{Start: start, End: end, Status: status, Filter: filter, Truncated: truncated}
		}
		return m.saveMetaLocked(meta)
	})
	m.mu.Unlock()
	if lockErr != nil {
		return "", "", lockErr
	}
	data, err := m.readLogRange(procID, start, end)
	if err != nil {
		return "", "", err
	}
	chunk := string(data)
	if filterRE != nil {
		var keep []string
		for _, line := range strings.Split(chunk, "\n") {
			if filterRE.MatchString(line) {
				keep = append(keep, line)
			}
		}
		chunk = strings.Join(keep, "\n")
	}
	if truncated {
		chunk += "\n[... 32 KiB read limit reached; call bash_output again]"
	}
	return chunk, status, nil
}

func (m *ProcessManager) readLogRange(procID string, start, end int64) ([]byte, error) {
	if end <= start {
		return nil, nil
	}
	f, err := os.Open(filepath.Join(m.dir, procID+".log"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(f, end-start))
}

func (m *ProcessManager) logTail(procID string, maxBytes int64) string {
	data, err := os.ReadFile(filepath.Join(m.dir, procID+".log"))
	if err != nil {
		return ""
	}
	if int64(len(data)) > maxBytes {
		data = data[int64(len(data))-maxBytes:]
	}
	return string(data)
}

func (m *ProcessManager) loadMeta(procID string) (*processMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loadMetaLocked(procID)
}

var validProcessID = regexp.MustCompile(`^proc_[0-9a-f]{32}$`)

func (m *ProcessManager) loadMetaLocked(procID string) (*processMeta, error) {
	// Process ids cross the model/tool boundary. Treat them as opaque tokens of
	// exactly the manager-generated shape before using one in a filesystem path;
	// otherwise a caller outside the sandbox could use ".." to make the host
	// consume a forged lease and signal an unrelated process.
	if !validProcessID.MatchString(procID) {
		return nil, fmt.Errorf("no such process %q", procID)
	}
	data, err := os.ReadFile(filepath.Join(m.dir, procID+".json"))
	if err != nil {
		return nil, fmt.Errorf("no such process %q", procID)
	}
	var meta processMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, err
	}
	// The embedded id is part of the trusted lease shape too: saveMetaLocked
	// uses it in paths, so accepting a mismatched value would reintroduce path
	// traversal through an otherwise valid lease filename.
	if !validProcessID.MatchString(meta.ID) || meta.ID != procID {
		return nil, fmt.Errorf("corrupt process lease %q", procID)
	}
	return &meta, nil
}

func (m *ProcessManager) saveMetaLocked(meta *processMeta) error {
	if !validProcessID.MatchString(meta.ID) {
		return fmt.Errorf("invalid process lease id %q", meta.ID)
	}
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(m.dir, meta.ID+".tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	_, writeErr := tmp.Write(data)
	closeErr := tmp.Close()
	if writeErr != nil {
		_ = os.Remove(tmpName)
		return writeErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpName)
		return closeErr
	}
	if err := os.Rename(tmpName, filepath.Join(m.dir, meta.ID+".json")); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func (m *ProcessManager) loadMetas() ([]processMeta, error) {
	entries, err := os.ReadDir(m.dir)
	if err != nil {
		return nil, err
	}
	var out []processMeta
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(m.dir, entry.Name()))
		if err != nil {
			continue
		}
		var meta processMeta
		if json.Unmarshal(data, &meta) == nil && meta.ID != "" {
			out = append(out, meta)
		}
	}
	return out, nil
}

// ProcessTools returns bash_output and kill_process for a manager. They are
// registered beside bash by hosts that enable run_in_background.
func ProcessTools(m *ProcessManager) []tool.Tool {
	return []tool.Tool{bashOutputTool{m}, killProcessTool{m}}
}

type bashOutputTool struct{ manager *ProcessManager }

func (t bashOutputTool) Spec() tool.Spec {
	return tool.Spec{
		Name: "bash_output", Version: "1",
		Effect:      tool.EffectReadOnly,
		Idempotent:  true,
		Description: "Read output produced by a background bash process since the previous read (filter is an optional regex).",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"process_id":{"type":"string"},
				"filter":{"type":"string"}
			},
			"required":["process_id"],
			"additionalProperties":false
		}`),
	}
}

func (t bashOutputTool) Execute(_ context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		ProcessID string `json:"process_id"`
		Filter    string `json:"filter"`
	}
	if err := json.Unmarshal(c.Input, &a); err != nil {
		return tool.TextResult("bad input: "+err.Error(), true), nil
	}
	if a.ProcessID == "" {
		return tool.TextResult("empty process_id", true), nil
	}
	readKey := c.IdempotencyKey
	if readKey == "" {
		readKey = c.CallID
	}
	chunk, status, err := t.manager.readOutput(a.ProcessID, c.RunID, readKey, a.Filter)
	if err != nil {
		return tool.TextResult(err.Error(), true), nil
	}
	return tool.TextResult(fmt.Sprintf("[%s status=%s]\n%s", a.ProcessID, status, chunk), false), nil
}

type killProcessTool struct{ manager *ProcessManager }

func (t killProcessTool) Spec() tool.Spec {
	return tool.Spec{
		Name: "kill_process", Version: "1",
		Effect:      tool.EffectExec,
		Description: "Terminate a background bash process (SIGTERM, then SIGKILL on the process group after 3s).",
		InputSchema: json.RawMessage(`{
			"type":"object",
			"properties":{"process_id":{"type":"string"}},
			"required":["process_id"],
			"additionalProperties":false
		}`),
	}
}

func (t killProcessTool) Execute(_ context.Context, c tool.Call) (tool.Result, error) {
	var a struct {
		ProcessID string `json:"process_id"`
	}
	if err := json.Unmarshal(c.Input, &a); err != nil {
		return tool.TextResult("bad input: "+err.Error(), true), nil
	}
	if a.ProcessID == "" {
		return tool.TextResult("empty process_id", true), nil
	}
	status, err := t.manager.killProcess(a.ProcessID, c.RunID)
	if err != nil {
		return tool.TextResult(err.Error(), true), nil
	}
	return tool.TextResult(fmt.Sprintf("%s: %s", a.ProcessID, status), false), nil
}
