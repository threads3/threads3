package coding

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/threads3/internal/secretflow"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/vault"
)

func processTool(t *testing.T, mgr *ProcessManager, name string) tool.Tool {
	t.Helper()
	for _, tt := range ProcessTools(mgr) {
		if tt.Spec().Name == name {
			return tt
		}
	}
	t.Fatalf("process tool %s missing", name)
	return nil
}

func executeProcessTool(t *testing.T, tt tool.Tool, runID, key, input string) string {
	t.Helper()
	res, err := tt.Execute(context.Background(), tool.Call{
		RunID: runID, CallID: key, IdempotencyKey: key,
		Input: json.RawMessage(input),
	})
	if err != nil {
		t.Fatal(err)
	}
	return res.Content[0].Text
}

func waitForFileText(t *testing.T, path, want string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ := os.ReadFile(path)
		if strings.Contains(string(data), want) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	data, _ := os.ReadFile(path)
	t.Fatalf("log did not contain %q: %q", want, data)
}

func writeCountProbeLease(t *testing.T, dir, name string, meta processMeta) {
	t.Helper()
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCountActiveProcessesIgnoresMissingAndTerminalLeases(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	missing := filepath.Join(t.TempDir(), "missing")
	if count, err := CountActiveProcesses(missing); err != nil || count != 0 {
		t.Fatalf("missing count=%d err=%v", count, err)
	}

	dir := t.TempDir()
	writeCountProbeLease(t, dir, "proc_00000000000000000000000000000000.json", processMeta{
		ID:     "proc_00000000000000000000000000000000",
		Status: processExited,
	})
	if count, err := CountActiveProcesses(dir); err != nil || count != 0 {
		t.Fatalf("terminal count=%d err=%v", count, err)
	}
}

func TestCountActiveProcessesCountsStartingLeaseAndRejectsCorruption(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	writeCountProbeLease(t, dir, "proc_00000000000000000000000000000000.json", processMeta{
		ID:     "proc_00000000000000000000000000000000",
		Status: processStarting,
	})
	if count, err := CountActiveProcesses(dir); err != nil || count != 1 {
		t.Fatalf("starting count=%d err=%v", count, err)
	}

	corrupt := t.TempDir()
	if err := os.WriteFile(filepath.Join(corrupt, "proc_00000000000000000000000000000000.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := CountActiveProcesses(corrupt); err == nil || !strings.Contains(err.Error(), "corrupt process lease") {
		t.Fatalf("corrupt lease error=%v", err)
	}
}

func TestCountActiveProcessesFailsClosedForIncompleteOrUnknownLeaseStates(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	for _, tc := range []struct {
		name   string
		status string
	}{
		{name: "incomplete running", status: processRunning},
		{name: "unknown future state", status: "future_running"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeCountProbeLease(t, dir, "proc_00000000000000000000000000000000.json", processMeta{
				ID:     "proc_00000000000000000000000000000000",
				Status: tc.status,
			})
			if count, err := CountActiveProcesses(dir); err != nil || count != 1 {
				t.Fatalf("count=%d err=%v", count, err)
			}
		})
	}
}

func TestCountActiveProcessesCountsLostLeaseWithSurvivingProcessGroup(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	// Crash recovery can mark a lease lost when the owner disappears after the
	// shell leader has already exited. A background worker in the same process
	// group can nevertheless continue writing, so rollback must not treat lost
	// as terminal merely because the durable turn is over.
	cmd := exec.Command("bash", "-c", "sleep 30 & exit 0")
	detachProcess(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pgid := cmd.Process.Pid
	startToken := processStartToken(pgid)
	defer func() { _ = signalKillGroup(pgid) }()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("orphaning shell: %v", err)
	}
	if !processGroupAlive(pgid) {
		t.Skip("orphaned worker did not retain the shell process group")
	}

	dir := t.TempDir()
	writeCountProbeLease(t, dir, "proc_00000000000000000000000000000000.json", processMeta{
		ID: "proc_00000000000000000000000000000000", Status: processLost,
		PID: pgid, PGID: pgid, StartToken: startToken,
	})
	if count, err := CountActiveProcesses(dir); err != nil || count != 1 {
		t.Fatalf("lost lease with surviving group count=%d err=%v", count, err)
	}
}

func TestCountActiveProcessesTracksLiveProcessUntilClose(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = mgr.Starter("run-count").Start(context.Background(), tool.ProcessSpec{Command: "sleep 30"})
	if err != nil {
		_ = mgr.Close()
		t.Fatal(err)
	}
	if count, err := CountActiveProcesses(dir); err != nil || count != 1 {
		_ = mgr.Close()
		t.Fatalf("live count=%d err=%v", count, err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		count, err := CountActiveProcesses(dir)
		if err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process lease still active after close: count=%d", count)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestBackgroundProcessOutputAndKill(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	work := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	starter := mgr.Starter("run-1")
	procID, pid, err := starter.Start(context.Background(), tool.ProcessSpec{
		Command: "echo ready; sleep 30", Workdir: work,
	})
	if err != nil {
		t.Fatal(err)
	}
	if procID == "" || pid <= 0 {
		t.Fatalf("bad start result %q %d", procID, pid)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "ready")

	outTool := processTool(t, mgr, "bash_output")
	out := executeProcessTool(t, outTool, "run-1", "read-1", `{"process_id":"`+procID+`"}`)
	if !strings.Contains(out, "status=running") || !strings.Contains(out, "ready") {
		t.Fatalf("bash_output = %q", out)
	}

	killTool := processTool(t, mgr, "kill_process")
	killed := executeProcessTool(t, killTool, "run-1", "kill-1", `{"process_id":"`+procID+`"}`)
	if !strings.Contains(killed, "killed") {
		t.Fatalf("kill_process = %q", killed)
	}
	out = executeProcessTool(t, outTool, "run-1", "read-2", `{"process_id":"`+procID+`"}`)
	if !strings.Contains(out, "status=killed") {
		t.Fatalf("post-kill output = %q", out)
	}
}

func TestProcessToolsRejectPathLikeProcessID(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "leases")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	forged := processMeta{ID: "../forged", RunID: "run-1", Status: processExited}
	data, err := json.Marshal(forged)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "forged.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	killTool := processTool(t, mgr, "kill_process")
	out := executeProcessTool(t, killTool, "run-1", "kill-forged", `{"process_id":"../forged"}`)
	if !strings.Contains(out, "no such process") {
		t.Fatalf("path-like process id was accepted: %q", out)
	}
}

func TestBackgroundProcessOutputCursorRetryIsStable(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	work := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	gate := filepath.Join(work, "go")
	starter := mgr.Starter("run-1")
	procID, _, err := starter.Start(context.Background(), tool.ProcessSpec{
		Command: "echo first; while [ ! -e go ]; do sleep 0.02; done; echo second; sleep 30",
		Workdir: work,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "first")
	outTool := processTool(t, mgr, "bash_output")
	first := executeProcessTool(t, outTool, "run-1", "same-key", `{"process_id":"`+procID+`"}`)
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "second")
	retry := executeProcessTool(t, outTool, "run-1", "same-key", `{"process_id":"`+procID+`"}`)
	if retry != first {
		t.Fatalf("idempotent retry changed:\nfirst %q\nretry %q", first, retry)
	}
	next := executeProcessTool(t, outTool, "run-1", "next-key", `{"process_id":"`+procID+`"}`)
	if !strings.Contains(next, "second") || strings.Contains(next, "first") {
		t.Fatalf("incremental read = %q", next)
	}
}

func TestFilteredOutputRetriesPartialTrailingLine(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	work := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	procID, _, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "printf 'abc'; while [ ! -e go ]; do sleep 0.02; done; printf 'def\\n'; sleep 30",
		Workdir: work,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "abc")
	outTool := processTool(t, mgr, "bash_output")
	first := executeProcessTool(t, outTool, "run-1", "filter-1", `{"process_id":"`+procID+`","filter":"^abcdef$"}`)
	if strings.Contains(first, "abcdef") {
		t.Fatalf("partial line unexpectedly matched: %q", first)
	}
	if err := os.WriteFile(filepath.Join(work, "go"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "abcdef")
	second := executeProcessTool(t, outTool, "run-1", "filter-2", `{"process_id":"`+procID+`","filter":"^abcdef$"}`)
	if !strings.Contains(second, "abcdef") {
		t.Fatalf("reassembled line did not match: %q", second)
	}
}

func TestBackgroundProcessTimeout(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	procID, _, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "echo before; sleep 30", Workdir: t.TempDir(), Timeout: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		meta, err := mgr.loadMeta(procID)
		if err == nil && meta.Status == processTimedOut {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	meta, _ := mgr.loadMeta(procID)
	t.Fatalf("process did not time out: %+v", meta)
}

func TestKillProcessReachesWorkerAfterShellExit(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	procID, shellPID, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "sleep 30 & echo started", Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "started")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && processAlive(shellPID) {
		time.Sleep(20 * time.Millisecond)
	}
	if processAlive(shellPID) {
		t.Fatal("shell did not exit after starting background worker")
	}
	// Give a broken implementation time to mark the lease exited merely because
	// the shell leader exited. The worker must keep the lease running.
	time.Sleep(600 * time.Millisecond)
	killTool := processTool(t, mgr, "kill_process")
	out := executeProcessTool(t, killTool, "run-1", "kill-worker", `{"process_id":"`+procID+`"}`)
	if !strings.Contains(out, "killed") {
		t.Fatalf("kill after shell exit = %q", out)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && processGroupAlive(shellPID) {
		time.Sleep(20 * time.Millisecond)
	}
	if processGroupAlive(shellPID) {
		t.Fatal("background worker survived kill_process")
	}
}

func TestKillProcessFromOtherManagerFailsClosedAfterShellExit(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	owner, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	procID, shellPID, err := owner.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "(trap '' TERM; exec sleep 30) & echo started; wait", Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "started")
	other, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	// Clean up the deliberately TERM-proof worker after the assertion. The test
	// owns this live process group, so this direct signal is not the uncertain
	// cross-manager path being exercised.
	defer signalKillGroup(shellPID)
	if _, err := other.killProcess(procID, "run-1"); err == nil ||
		!strings.Contains(err.Error(), "refusing to signal") {
		t.Fatalf("cross-manager kill error = %v, want fail-closed refusal", err)
	}
	meta, err := other.loadMeta(procID)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != processLost {
		t.Fatalf("cross-manager kill status %q, want lost", meta.Status)
	}
	if !processGroupAlive(shellPID) {
		t.Fatal("test worker exited before fail-closed assertion")
	}
}

func TestProcessManagerCloseKillsProcessGroup(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	work := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	procID, shellPID, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "sleep 30 & echo $! > child.pid; wait", Workdir: work,
	})
	if err != nil {
		t.Fatal(err)
	}
	var childPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, _ := os.ReadFile(filepath.Join(work, "child.pid"))
		if n, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &childPID); err == nil && n == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("child pid was not written")
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (processAlive(shellPID) || processAlive(childPID)) {
		time.Sleep(20 * time.Millisecond)
	}
	if processAlive(shellPID) || processAlive(childPID) {
		t.Fatalf("process group survived close: shell %d child %d", shellPID, childPID)
	}
	meta, err := mgr.loadMeta(procID)
	if err != nil || meta.Status != processKilled {
		t.Fatalf("meta %+v err %v", meta, err)
	}
}

func TestConcurrentOutputPollPreservesExitStatus(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	owner, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	reader, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	procID, _, err := owner.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "echo done", Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				_, _, _ = reader.readOutput(procID, "run-1", fmt.Sprintf("reader-%d-%d", i, n), "")
			}
		}(i)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		meta, err := owner.loadMeta(procID)
		if err == nil && meta.Status == processExited {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	meta, err := owner.loadMeta(procID)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != processExited {
		t.Fatalf("concurrent output poll erased exit status: %+v", meta)
	}
}

func TestProcessManagerRecoversCrashedOwner(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	procID, pid, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "sleep 30", Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crashed owner by making the persisted owner identity neither
	// the current process nor a live verifiable process. The child identity is
	// left intact, so recovery may prove ownership before killing it.
	mgr.mu.Lock()
	meta, err := mgr.loadMetaLocked(procID)
	if err != nil {
		mgr.mu.Unlock()
		t.Fatal(err)
	}
	meta.OwnerPID = 999999
	meta.OwnerStart = "definitely-not-live"
	if err := mgr.saveMetaLocked(meta); err != nil {
		mgr.mu.Unlock()
		t.Fatal(err)
	}
	mgr.mu.Unlock()

	recovered, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	defer mgr.Close()
	meta, err = recovered.loadMeta(procID)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != processKilled {
		t.Fatalf("recovery status %+v", meta)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && processAlive(pid) {
		time.Sleep(20 * time.Millisecond)
	}
	if processAlive(pid) {
		t.Fatal("orphaned child survived recovery")
	}
}

func TestProcessManagerRecoveryFailsClosedForTermProofWorker(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	procID, shellPID, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "(trap '' TERM; exec sleep 30) & echo started; wait", Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "started")
	mgr.mu.Lock()
	meta, err := mgr.loadMetaLocked(procID)
	if err != nil {
		mgr.mu.Unlock()
		t.Fatal(err)
	}
	meta.OwnerPID = 999999
	meta.OwnerStart = "definitely-not-live"
	if err := mgr.saveMetaLocked(meta); err != nil {
		mgr.mu.Unlock()
		t.Fatal(err)
	}
	mgr.mu.Unlock()

	recovered, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	meta, err = recovered.loadMeta(procID)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != processLost {
		t.Fatalf("recovery status %+v, want lost", meta)
	}
	if !processGroupAlive(shellPID) {
		t.Fatal("TERM-proof worker unexpectedly exited")
	}
	// The original manager still owns the in-memory handle in this test and can
	// clean up the deliberately surviving worker without using recovery proof.
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && processGroupAlive(shellPID) {
		time.Sleep(20 * time.Millisecond)
	}
	if processGroupAlive(shellPID) {
		t.Fatal("test worker survived owner cleanup")
	}
}

func TestProcessGroupAliveIgnoresZombieMembers(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	cmd := exec.Command("true")
	cmd.SysProcAttr = sysProcAttr()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	defer func() { _ = cmd.Wait() }()
	processExists := func() bool {
		return exec.Command("ps", "-o", "pid=", "-p", fmt.Sprintf("%d", pid)).Run() == nil
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if processExists() && !processAlive(pid) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !processExists() {
		t.Skip("test environment reaped the unridden child before the zombie check")
	}
	if processAlive(pid) {
		t.Fatal("child did not become a zombie")
	}
	if processGroupAlive(pid) {
		t.Fatal("zombie-only process group counted as live")
	}
}

func TestProcessManagerMarksLeaderlessWorkerLost(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	procID, shellPID, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "sleep 30 & echo started", Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "started")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && processAlive(shellPID) {
		time.Sleep(20 * time.Millisecond)
	}
	if processAlive(shellPID) {
		t.Fatal("shell did not exit")
	}
	mgr.mu.Lock()
	meta, err := mgr.loadMetaLocked(procID)
	if err != nil {
		mgr.mu.Unlock()
		t.Fatal(err)
	}
	meta.OwnerPID = 999999
	meta.OwnerStart = "definitely-not-live"
	if err := mgr.saveMetaLocked(meta); err != nil {
		mgr.mu.Unlock()
		t.Fatal(err)
	}
	mgr.mu.Unlock()

	recovered, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	meta, err = recovered.loadMeta(procID)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != processLost {
		t.Fatalf("leaderless worker recovery status %+v", meta)
	}
	// The live in-memory owner still cleans up the worker at test end. Crash
	// recovery deliberately fails closed here: group membership alone cannot
	// distinguish the original leaderless workers from a recycled process group.
}

func TestBackgroundProcessStartIsIdempotent(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	mgr, err := NewProcessManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	spec := tool.ProcessSpec{
		Command: "sleep 30", Workdir: t.TempDir(), IdempotencyKey: "thread/call",
	}
	id1, pid1, err := mgr.Starter("run-1").Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	id2, pid2, err := mgr.Starter("run-1").Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if id1 != id2 || pid1 != pid2 {
		t.Fatalf("retried start duplicated process: %s/%d vs %s/%d", id1, pid1, id2, pid2)
	}
}

func TestBackgroundProcessRedactsResolvedSecrets(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	refs := []vault.Reference{{Name: "token", Value: "supersecret"}}
	ctx := context.WithValue(context.Background(), secretflow.Key(), refs)
	procID, _, err := mgr.Starter("run-1").Start(ctx, tool.ProcessSpec{
		Command: "printf 'out-supersecret\\n'", Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	meta, err := mgr.loadMeta(procID)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(meta.Command, "supersecret") || !strings.Contains(meta.Command, "[secret:token]") {
		t.Fatalf("lease command was not redacted: %q", meta.Command)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "[secret:token]")
	logData, err := os.ReadFile(filepath.Join(dir, procID+".log"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(logData), "supersecret") {
		t.Fatalf("process log retained plaintext secret: %q", logData)
	}
}

func TestRedactingWriterMatchesSecretAcrossWrites(t *testing.T) {
	var buf bytes.Buffer
	w := newRedactingWriter(&buf, []vault.Reference{{Name: "token", Value: "supersecret"}})
	if _, err := w.Write([]byte("prefix super")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("secret suffix")); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); strings.Contains(got, "supersecret") || !strings.Contains(got, "[secret:token]") {
		t.Fatalf("redacted stream = %q", got)
	}
}

func TestRecoveredStartingLeaseDoesNotDuplicateRetry(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	procID := "proc_0123456789abcdef0123456789abcdef"
	lease := processMeta{
		ID: procID, RunID: "run-1", OwnerPID: 999999, OwnerStart: "dead-owner",
		Command: "sleep 30", StartKey: "thread/call", Status: processStarting,
	}
	data, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, procID+".json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	recovered, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	meta, err := recovered.loadMeta(procID)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != processLost {
		t.Fatalf("starting lease after recovery: %+v", meta)
	}
	_, _, err = recovered.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "sleep 30", Workdir: t.TempDir(), IdempotencyKey: "thread/call",
	})
	if err == nil || !strings.Contains(err.Error(), "outcome is unknown") {
		t.Fatalf("retry after unknown start = %v", err)
	}
}

func TestRedactingWriterMatchesEscapedSecretAcrossWrites(t *testing.T) {
	var buf bytes.Buffer
	w := newRedactingWriter(&buf, []vault.Reference{{Name: "token", Value: `a"b`}})
	if _, err := w.Write([]byte(`{"token":"a\"`)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte(`b"}`)); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	got := buf.String()
	if strings.Contains(got, `a\"b`) || strings.Contains(got, `a"b`) || !strings.Contains(got, "[secret:token]") {
		t.Fatalf("escaped redacted stream = %q", got)
	}
}

func TestCappedLogWriterBoundsVerboseOutput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.log")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := &cappedLogWriter{f: f}
	input := strings.Repeat("x", processLogMax+1024)
	n, err := w.Write([]byte(input))
	if err != nil || n != len(input) {
		t.Fatalf("write = %d, %v", n, err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > processLogMax+128 {
		t.Fatalf("log grew past cap: %d", len(data))
	}
	if !strings.Contains(string(data), "background log truncated") {
		t.Fatal("truncation marker missing")
	}
}

func TestCappedLogWriterDoesNotMarkUntruncatedOutput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.log")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := &cappedLogWriter{f: f}
	if _, err := w.Write([]byte("short\n")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "short\n" {
		t.Fatalf("untruncated log = %q", data)
	}
}

func TestAwaitStartedReturnsImmediateFailureOutput(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	mgr, err := NewProcessManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	procID, _, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		Command: "echo failure-detail >&2; exit 7", Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waiter, ok := mgr.Starter("run-1").(tool.StartWaiter)
	if !ok {
		t.Fatal("starter does not implement StartWaiter")
	}
	exited, code, tail, err := waiter.AwaitStarted(context.Background(), procID, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !exited || code != 7 || !strings.Contains(tail, "failure-detail") {
		t.Fatalf("await = exited %v code %d tail %q", exited, code, tail)
	}
}

func TestBackgroundProcessUsesExactEnvironment(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	procID, _, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		// Keep PATH out of the exact environment. printf is a shell builtin, so
		// success proves the command ran while the small output marker proves
		// the supplied variable—not ambient parent state—was visible.
		Command: "printf 'bg=%s' \"$THREADS3_TEST_BG_VALUE\"",
		Workdir: t.TempDir(),
		Env:     []string{"THREADS3_TEST_BG_VALUE=exact"},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "bg=exact")
}

func TestBackgroundProcessEmptyEnvironmentDoesNotInherit(t *testing.T) {
	if !processesSupported {
		t.Skip("managed background processes unsupported")
	}
	dir := t.TempDir()
	mgr, err := NewProcessManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	t.Setenv("THREADS3_TEST_PARENT_MARKER", "inherited")
	procID, _, err := mgr.Starter("run-1").Start(context.Background(), tool.ProcessSpec{
		// Parameter expansion is shell built-in syntax, so the command can
		// report the marker's absence without relying on PATH or any external
		// executable. bash supplies its own default PATH, which makes PATH a
		// misleading inheritance probe even when exec.Cmd receives an empty
		// environment correctly.
		Command: "if [ -z \"${THREADS3_TEST_PARENT_MARKER+x}\" ]; then echo empty-env; else echo inherited-env; fi",
		Workdir: t.TempDir(),
		Env:     []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForFileText(t, filepath.Join(dir, procID+".log"), "empty-env")
}
