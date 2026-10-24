package sandbox

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// --- bwrap arg construction (platform-independent) --------------------------

func TestBwrapArgs(t *testing.T) {
	ws := t.TempDir()
	sd := t.TempDir()
	cache := t.TempDir()
	s := Spec{
		Mode: ModeWorkspaceWrite, Workspace: ws,
		WritableRoots: []string{cache},
		DenyWrite:     []string{sd},
	}
	args := bwrapArgs(s)
	got := strings.Join(args, " ")
	for _, want := range []string{
		"--ro-bind / /",
		"--bind " + ws + " " + ws,
		"--bind " + cache + " " + cache,
		"--ro-bind " + sd + " " + sd,
		"--tmpfs /tmp", "--dev /dev", "--proc /proc",
		"--die-with-parent", "--unshare-net",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("bwrap args missing %q:\n%s", want, got)
		}
	}
	if args[len(args)-1] != "--" {
		t.Fatalf("args must end with --: %v", args)
	}
	// Network allowed → no --unshare-net.
	s.Network = true
	if strings.Contains(strings.Join(bwrapArgs(s), " "), "--unshare-net") {
		t.Fatal("network-on still unshares net")
	}
	// read-only mounts the workspace read-only.
	s.Network = false
	s.Mode = ModeReadOnly
	ro := strings.Join(bwrapArgs(s), " ")
	if !strings.Contains(ro, "--ro-bind "+ws+" "+ws) {
		t.Fatalf("read-only mode should ro-bind workspace:\n%s", ro)
	}
	if strings.Contains(ro, "--bind "+ws) {
		t.Fatal("read-only mode must not rw-bind workspace")
	}
}

// --- seatbelt profile construction ------------------------------------------

func TestSeatbeltProfile(t *testing.T) {
	ws := t.TempDir()
	sd := t.TempDir()
	p, err := seatbeltProfile(Spec{
		Mode: ModeWorkspaceWrite, Workspace: ws, DenyWrite: []string{sd}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"(allow default)", "(deny file-write*)",
		"(subpath " + sbpl(resolve(ws)) + ")",
		`(literal "/dev/null")`, `(regex #"^/dev/fd/")`,
		"(deny file-write* (subpath " + sbpl(resolve(sd)) + "))",
		"(deny network*)", `(allow network* (local unix))`,
	} {
		if !strings.Contains(p, want) {
			t.Fatalf("profile missing %q:\n%s", want, p)
		}
	}
	// DenyWrite must come AFTER the workspace allow (later rules win).
	if strings.Index(p, "(deny file-write* (subpath") <
		strings.Index(p, "(allow file-write* (subpath") {
		t.Fatal("DenyWrite rule must follow the allow rules")
	}
	// Network on → no deny.
	p2, _ := seatbeltProfile(Spec{Mode: ModeReadOnly, Network: true})
	if strings.Contains(p2, "(deny network*)") {
		t.Fatal("network-on still denies")
	}
	// read-only: no workspace allow.
	if strings.Contains(p2, "subpath "+sbpl(resolve(ws))) {
		t.Fatal("read-only must not allow workspace writes")
	}
	// SBPL escaping.
	if got := sbpl(`a"b\c`); got != `"a\"b\\c"` {
		t.Fatalf("sbpl = %s", got)
	}
}

// --- darwin end-to-end -------------------------------------------------------

func seatbeltOrSkip(t *testing.T) seatbelt {
	t.Helper()
	if runtime.GOOS != "darwin" {
		t.Skip("seatbelt tests require darwin")
	}
	sb := seatbelt{}
	if !sb.Available() {
		t.Skip("sandbox-exec not present")
	}
	return sb
}

func runSB(t *testing.T, s Spec, argv ...string) (string, error) {
	t.Helper()
	cmd, err := seatbelt{}.Wrap(context.Background(), s, argv)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	cmd.Dir = s.Workspace
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestSeatbeltWorkspaceWrite(t *testing.T) {
	seatbeltOrSkip(t)
	ws := t.TempDir()
	sd := filepath.Join(ws, ".threads3")
	if err := os.MkdirAll(sd, 0o755); err != nil {
		t.Fatal(err)
	}
	s := Spec{Mode: ModeWorkspaceWrite, Workspace: ws, DenyWrite: []string{sd}}

	// Write inside the workspace works.
	out, err := runSB(t, s, "bash", "-c", "echo hi > inside.txt && cat inside.txt")
	if err != nil || !strings.Contains(out, "hi") {
		t.Fatalf("workspace write: %v %s", err, out)
	}
	// Write to $HOME outside workspace/TMPDIR fails.
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	escape := filepath.Join(home, ".threads3-sbtest-"+filepath.Base(t.TempDir()))
	t.Cleanup(func() { os.RemoveAll(escape) })
	if out, err := runSB(t, s, "bash", "-c",
		"echo x > "+escape); err == nil {
		t.Fatalf("escape write unexpectedly succeeded: %s", out)
	}
	if _, err := os.Stat(escape); err == nil {
		t.Fatal("escape file was created")
	}
	// State dir is denied even though it sits inside the workspace.
	if out, err := runSB(t, s, "bash", "-c",
		"echo x > .threads3/db.txt"); err == nil {
		t.Fatalf("state-dir write unexpectedly succeeded: %s", out)
	}
	// Dev tools still run (git init writes inside the workspace, which
	// workspace-write allows).
	if out, err := runSB(t, s, "go", "version"); err != nil {
		t.Fatalf("go version in sandbox: %v %s", err, out)
	}
	if out, err := runSB(t, s, "bash", "-c",
		"git init -q && git status --porcelain"); err != nil {
		t.Fatalf("git status in sandbox: %v %s", err, out)
	}
}

func TestSeatbeltReadOnly(t *testing.T) {
	seatbeltOrSkip(t)
	// The workspace must not sit under TMPDIR or /private/tmp (both are
	// scratch-writable by profile) to prove the mode denies writes.
	ws, err := os.MkdirTemp("/var/tmp", "sb-ro-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(ws) })
	s := Spec{Mode: ModeReadOnly, Workspace: ws}
	if out, err := runSB(t, s, "bash", "-c", "echo x > ro.txt"); err == nil {
		t.Fatalf("read-only workspace write succeeded: %s", out)
	}
	if _, err := os.Stat(filepath.Join(ws, "ro.txt")); err == nil {
		t.Fatal("ro.txt was created in read-only mode")
	}
}

func TestSeatbeltNetwork(t *testing.T) {
	seatbeltOrSkip(t)
	ws := t.TempDir()
	off := Spec{Mode: ModeWorkspaceWrite, Workspace: ws}
	if out, err := runSB(t, off, "bash", "-c",
		"curl -sS -m 5 -o /dev/null http://example.com || nc -z -w 3 1.1.1.1 80"); err == nil {
		t.Fatalf("network-off connection succeeded: %s", out)
	}
	// Network-on only checked when the machine actually has connectivity.
	if _, err := exec.CommandContext(context.Background(),
		"curl", "-sS", "-m", "3", "-o", "/dev/null",
		"http://example.com").CombinedOutput(); err != nil {
		t.Skip("machine has no outbound network; skipping network-on half")
	}
	on := Spec{Mode: ModeWorkspaceWrite, Workspace: ws, Network: true}
	if out, err := runSB(t, on, "bash", "-c",
		"curl -sS -m 5 -o /dev/null http://example.com"); err != nil {
		t.Fatalf("network-on connection failed: %v %s", err, out)
	}
}

// TestSeatbeltLoopback: with network off, a dev server may bind and be
// reached on loopback while remote hosts stay unreachable. (Seatbelt's
// "localhost" filter covers every local interface address, so binding
// 0.0.0.0 is not preventable — documented as a known limitation.)
func TestSeatbeltLoopback(t *testing.T) {
	seatbeltOrSkip(t)
	ws := t.TempDir()
	off := Spec{Mode: ModeWorkspaceWrite, Workspace: ws}
	script := `
import socket, threading
s = socket.socket(); s.bind(("127.0.0.1", 0)); s.listen(1)
port = s.getsockname()[1]
def serve():
    c, _ = s.accept(); c.sendall(b"pong"); c.close()
threading.Thread(target=serve).start()
c = socket.create_connection(("127.0.0.1", port), timeout=3)
print(c.recv(4).decode())
`
	out, err := runSB(t, off, "python3", "-c", script)
	if err != nil || !strings.Contains(out, "pong") {
		t.Fatalf("loopback server in sandbox: %v %s", err, out)
	}
	out, err = runSB(t, off, "python3", "-c",
		`import socket; socket.create_connection(("1.1.1.1", 80), timeout=3); print("connected")`)
	if err == nil && strings.Contains(out, "connected") {
		t.Fatalf("remote connection succeeded with network off: %s", out)
	}
}

// TestStricter orders sandbox modes by restrictiveness.
func TestStricter(t *testing.T) {
	cases := []struct {
		a, b, want Mode
	}{
		{ModeNone, ModeReadOnly, ModeReadOnly},
		{ModeWorkspaceWrite, ModeNone, ModeWorkspaceWrite},
		{ModeReadOnly, ModeWorkspaceWrite, ModeReadOnly},
		{"", ModeWorkspaceWrite, ModeWorkspaceWrite},
		{ModeNone, "", ModeNone},
	}
	for _, tc := range cases {
		if got := Stricter(tc.a, tc.b); got != tc.want {
			t.Fatalf("Stricter(%q,%q) = %q, want %q", tc.a, tc.b, got, tc.want)
		}
	}
}
