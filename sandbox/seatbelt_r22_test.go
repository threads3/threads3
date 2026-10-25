//go:build darwin

package sandbox

import (
	"fmt"
	"os/exec"
	"testing"
	"time"
)

// A sandboxed process can signal its own children but not unrelated
// same-user processes. Skipped when sandbox-exec is unavailable.
func TestSeatbeltSignalIsolation(t *testing.T) {
	if _, err := exec.LookPath("sandbox-exec"); err != nil {
		t.Skip("sandbox-exec not available")
	}
	victim := exec.Command("sleep", "60")
	if err := victim.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = victim.Process.Kill(); _ = victim.Wait() }()
	pid := victim.Process.Pid
	prof, err := seatbeltProfile(Spec{Mode: ModeWorkspaceWrite, Workspace: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	// foreign pid: denied — the sleep stays alive
	_, _ = exec.Command("sandbox-exec", "-p", prof, "/bin/bash", "-c",
		fmt.Sprintf("kill %d", pid)).CombinedOutput()
	time.Sleep(200 * time.Millisecond)
	if err := victim.Process.Signal(sig0()); err != nil {
		t.Fatalf("foreign process was killed")
	}
	// own child: kill works
	out, err := exec.Command("sandbox-exec", "-p", prof, "/bin/bash", "-c",
		"sleep 30 & kill $!; wait $! 2>/dev/null; echo done").CombinedOutput()
	if err != nil || string(out) != "done\n" {
		t.Fatalf("own-child kill: %v %s", err, out)
	}
}
