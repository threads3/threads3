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
	sd := filepath.Join(ws, ".threads3") // DenyWrite inside the writable workspace
	if err := os.Mkdir(sd, 0o755); err != nil {
		t.Fatal(err)
	}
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
		"--bind " + resolve(ws) + " " + resolve(ws),
		"--bind " + resolve(cache) + " " + resolve(cache),
		"--ro-bind " + resolve(sd) + " " + resolve(sd),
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
	// bwrap mounts in order: a workspace below /tmp (t.TempDir on Linux)
	// must be bound after the scratch tmpfs, or the tmpfs hides it
	if tm, b := strings.Index(got, "--tmpfs /tmp"), strings.Index(got, "--bind "+resolve(ws)); tm > b {
		t.Fatalf("scratch tmpfs after the workspace bind:\n%s", got)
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
	if !strings.Contains(ro, "--ro-bind "+resolve(ws)+" "+resolve(ws)) {
		t.Fatalf("read-only mode should ro-bind workspace:\n%s", ro)
	}
	if strings.Contains(ro, "--bind "+resolve(ws)) {
		t.Fatal("read-only mode must not rw-bind workspace")
	}
}

func TestBwrapReadRootsRemainVisibleWithoutRestrictedReads(t *testing.T) {
	ws, root := t.TempDir(), t.TempDir()
	args := bwrapArgs(Spec{Mode: ModeWorkspaceWrite, Workspace: ws, ReadRoots: []string{root}})
	got := strings.Join(args, " ")
	// Both paths normally live below /tmp in tests. The workspace has its own
	// later bind, while an explicit read root outside the workspace must also
	// be bound after the scratch tmpfs; otherwise linking metadata or a
	// toolchain under host /tmp disappears even though unrestricted mode meant
	// to keep the ordinary host read view.
	if !strings.Contains(got, "--ro-bind "+resolve(root)+" "+resolve(root)) {
		t.Fatalf("explicit read root hidden by scratch tmpfs in unrestricted mode:\n%s", got)
	}
	if strings.Index(got, "--ro-bind "+resolve(root)) < strings.Index(got, "--tmpfs /tmp") {
		t.Fatalf("read root must be mounted after scratch tmpfs:\n%s", got)
	}
}

func TestBwrapResolvesSymlinks(t *testing.T) {
	realWS := t.TempDir()
	sd := filepath.Join(realWS, ".threads3")
	if err := os.Mkdir(sd, 0o755); err != nil {
		t.Fatal(err)
	}
	linkDir := t.TempDir()
	wsLink := filepath.Join(linkDir, "ws-link")
	if err := os.Symlink(realWS, wsLink); err != nil {
		t.Skip("symlinks unavailable:", err)
	}
	got := strings.Join(bwrapArgs(Spec{
		Mode:      ModeWorkspaceWrite,
		Workspace: wsLink,
		DenyRead:  []string{filepath.Join(wsLink, ".threads3")},
	}), " ")
	wantWS := resolve(realWS)
	wantSD := resolve(sd)
	if !strings.Contains(got, "--bind "+wantWS+" "+wantWS) {
		t.Fatalf("workspace symlink not resolved:\n%s", got)
	}
	if !strings.Contains(got, "--tmpfs "+wantSD) || !strings.Contains(got, "--remount-ro "+wantSD) {
		t.Fatalf("DenyRead symlink target not hidden:\n%s", got)
	}
}

// --- seatbelt profile construction ------------------------------------------

func TestSeatbeltProfile(t *testing.T) {
	ws := t.TempDir()
	sd := t.TempDir()
	p := seatbeltProfile(Spec{
		Mode: ModeWorkspaceWrite, Workspace: ws, DenyWrite: []string{sd}})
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
	p2 := seatbeltProfile(Spec{Mode: ModeReadOnly, Network: true})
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

// --- read restrictions --------------------------------------------------------

func TestSeatbeltProfileOrdersReadRules(t *testing.T) {
	ws, sd, skills := t.TempDir(), t.TempDir(), t.TempDir()
	p := seatbeltProfile(Spec{Mode: ModeReadOnly, Workspace: ws, DenyRead: []string{sd}, AllowRead: []string{skills}})
	deny := strings.Index(p, "(deny file-read* (subpath "+sbpl(resolve(sd))+"))")
	allow := strings.Index(p, "(allow file-read* (subpath "+sbpl(resolve(skills))+"))")
	if deny < 0 || allow < 0 || allow < deny {
		t.Fatalf("the AllowRead exception must follow the DenyRead rule (later rules win):\n%s", p)
	}
	if strings.Contains(p, "(deny file-read*)\n") {
		t.Fatalf("DenyRead alone must not restrict all reads:\n%s", p)
	}
	// restricted reads: global deny, metadata allowed, then allowlist, then DenyRead and AllowRead last
	root := t.TempDir()
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	p = seatbeltProfile(Spec{Mode: ModeReadOnly, Workspace: ws, RestrictReads: true, ReadRoots: []string{root}, DenyRead: []string{sd}, AllowRead: []string{skills}})
	order := []string{"(deny file-read*)\n", "(allow file-read-metadata)", "(allow file-read* (literal \"/\"))", "(allow file-read* (subpath " + sbpl(resolve("/usr")) + "))",
		"(allow file-read* (subpath " + sbpl(resolve(root)) + "))", "(allow file-read* (subpath " + sbpl(resolve(ws)) + "))",
		"(deny file-read* (subpath " + sbpl(resolve(sd)) + "))", "(allow file-read* (subpath " + sbpl(resolve(skills)) + "))"}
	last := -1
	for _, o := range order {
		i := strings.Index(p, o)
		if i < 0 || i < last {
			t.Fatalf("rule %q missing or out of order:\n%s", o, p)
		}
		last = i
	}
	// Host scratch directories must not become implicit networked read roots:
	// they can contain other applications' temporary data. Callers that need
	// scratch pass a narrow agent-owned directory through ReadRoots explicitly.
	for _, scratchRoot := range []string{scratch, "/tmp"} {
		if strings.Contains(p, "(allow file-read* (subpath "+sbpl(resolve(scratchRoot))+"))") {
			t.Fatalf("host scratch root %q must not be readable by default:\n%s", scratchRoot, p)
		}
	}
}

func TestSeatbeltNoLocalNetworkHasNoExceptions(t *testing.T) {
	p := seatbeltProfile(Spec{Mode: ModeReadOnly, NoLocalNetwork: true})
	if !strings.Contains(p, "(deny network*)") || strings.Contains(p, "allow network") {
		t.Fatalf("no exceptions expected:\n%s", p)
	}
	p = seatbeltProfile(Spec{Mode: ModeReadOnly})
	if !strings.Contains(p, "allow network-outbound (remote ip \"localhost:*\")") {
		t.Fatalf("the default keeps localhost:\n%s", p)
	}
}

func TestBwrapReadRestrictions(t *testing.T) {
	// the engine's layout: the state dir in the workspace, skills inside it
	ws, root := t.TempDir(), t.TempDir()
	sd := filepath.Join(ws, ".threads3")
	skills := filepath.Join(sd, "skills")
	if err := os.MkdirAll(skills, 0o755); err != nil {
		t.Fatal(err)
	}
	args := bwrapArgs(Spec{Mode: ModeReadOnly, Workspace: ws, DenyRead: []string{sd}, AllowRead: []string{skills}})
	got := strings.Join(args, " ")
	rsd, rskills, rws, rroot := resolve(sd), resolve(skills), resolve(ws), resolve(root)
	tm := strings.Index(got, "--tmpfs "+rsd)
	rb := strings.Index(got, "--ro-bind "+rskills+" "+rskills)
	ro := strings.Index(got, "--remount-ro "+rsd)
	if tm < 0 || rb < tm || ro < rb || !strings.Contains(got, "--ro-bind / /") {
		t.Fatalf("DenyRead = tmpfs, AllowRead re-bound after it, then the tmpfs read-only:\n%s", got)
	}
	// DenyWrite / AllowRead never bring back host paths the view hides:
	// /tmp is the scratch tmpfs, an unrelated dir below it stays hidden
	other := filepath.Join("/tmp", "threads3-sbtest-not-bound")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(other)
	got = strings.Join(bwrapArgs(Spec{Mode: ModeReadOnly, Workspace: ws, DenyWrite: []string{"/tmp", other}, AllowRead: []string{other}}), " ")
	if strings.Contains(got, "--ro-bind /tmp /tmp") || strings.Contains(got, "--ro-bind "+resolve(other)) {
		t.Fatalf("host /tmp re-exposed over the scratch tmpfs:\n%s", got)
	}
	args = bwrapArgs(Spec{Mode: ModeReadOnly, Workspace: ws, RestrictReads: true, ReadRoots: []string{root}})
	got = strings.Join(args, " ")
	if strings.Contains(got, "--ro-bind / /") || !strings.Contains(got, "--ro-bind-try /usr /usr") || !strings.Contains(got, "--ro-bind "+rroot+" "+rroot) || !strings.Contains(got, "--ro-bind "+rws+" "+rws) || !strings.Contains(got, "--unshare-net") {
		t.Fatalf("restricted reads:\n%s", got)
	}
}

func TestSeatbeltDenyReadAndAllowRead(t *testing.T) {
	seatbeltOrSkip(t)
	base, err := os.MkdirTemp(os.Getenv("HOME"), "t3-sbread-")
	if err != nil {
		t.Skip("cannot create a dir outside TMPDIR")
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	ws := filepath.Join(base, "ws")
	sd := filepath.Join(ws, ".threads3")
	os.MkdirAll(filepath.Join(sd, "skills"), 0o755)
	os.WriteFile(filepath.Join(ws, "ok.txt"), []byte("fine"), 0o644)
	os.WriteFile(filepath.Join(sd, "server.token"), []byte("SECRET"), 0o600)
	os.WriteFile(filepath.Join(sd, "skills", "run.sh"), []byte("echo skill-ran\n"), 0o755)
	s := Spec{Mode: ModeWorkspaceWrite, Workspace: ws, DenyWrite: []string{sd}, DenyRead: []string{sd}, AllowRead: []string{filepath.Join(sd, "skills")}}
	if out, err := runSB(t, s, "bash", "-c", "cat .threads3/server.token"); err == nil || strings.Contains(out, "SECRET") {
		t.Fatalf("the token was readable: %v %q", err, out)
	}
	if out, err := runSB(t, s, "bash", "-c", "cat ok.txt"); err != nil || !strings.Contains(out, "fine") {
		t.Fatalf("a workspace file must stay readable: %v %q", err, out)
	}
	if out, err := runSB(t, s, "bash", "-c", "bash .threads3/skills/run.sh"); err != nil || !strings.Contains(out, "skill-ran") {
		t.Fatalf("a skills script must run: %v %q", err, out)
	}
	if out, err := runSB(t, s, "bash", "-c", "echo x > .threads3/skills/evil.sh"); err == nil {
		t.Fatalf("skills must stay read-only: %q", out)
	}
	if out, err := runSB(t, s, "bash", "-c", "ls .threads3"); err == nil && strings.Contains(out, "server.token") {
		t.Fatalf("the state dir was listable: %q", out)
	}
}

func TestSeatbeltRestrictReadsAndNoLocalNetwork(t *testing.T) {
	seatbeltOrSkip(t)
	base, err := os.MkdirTemp(os.Getenv("HOME"), "t3-sbrestrict-")
	if err != nil {
		t.Skip("cannot create a dir outside TMPDIR")
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	scratch := filepath.Join(base, "scratch")
	other := filepath.Join(base, "other")
	os.MkdirAll(scratch, 0o755)
	os.MkdirAll(other, 0o755)
	os.WriteFile(filepath.Join(scratch, "mine.txt"), []byte("mine"), 0o644)
	os.WriteFile(filepath.Join(other, "secret.txt"), []byte("OTHER"), 0o644)
	s := Spec{Mode: ModeReadOnly, Workspace: scratch, WritableRoots: []string{scratch}, RestrictReads: true, NoLocalNetwork: true}
	if out, err := runSB(t, s, "bash", "-c", "cat "+filepath.Join(scratch, "mine.txt")); err != nil || !strings.Contains(out, "mine") {
		t.Fatalf("a read root must be readable: %v %q", err, out)
	}
	if out, err := runSB(t, s, "bash", "-c", "cat "+filepath.Join(other, "secret.txt")); err == nil || strings.Contains(out, "OTHER") {
		t.Fatalf("a path outside the roots was readable: %v %q", err, out)
	}
	if out, err := runSB(t, s, "bash", "-c", "cat $HOME/.zshrc $HOME/.ssh/id_rsa 2>&1 | head -c 100; test $(cat $HOME/.zshrc 2>/dev/null | wc -c) -eq 0"); err != nil {
		t.Fatalf("home dotfiles must not be readable: %v %q", err, out)
	}
}

func TestSeatbeltDenyReadIgnoresCaseOnCaseInsensitiveFilesystems(t *testing.T) {
	seatbeltOrSkip(t)
	base, err := os.MkdirTemp(os.Getenv("HOME"), "t3-sbcase-")
	if err != nil {
		t.Skip("cannot create a dir outside TMPDIR")
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	ws := filepath.Join(base, "ws")
	sd := filepath.Join(ws, ".threads3")
	os.MkdirAll(filepath.Join(sd, "skills"), 0o755)
	os.WriteFile(filepath.Join(sd, "server.token"), []byte("SECRET"), 0o600)
	os.WriteFile(filepath.Join(sd, "skills", "run.sh"), []byte("echo skill-ran\n"), 0o755)
	if _, err := os.Stat(filepath.Join(ws, ".THREADS3")); err != nil {
		t.Skip("case-sensitive filesystem")
	}
	s := Spec{Mode: ModeWorkspaceWrite, Workspace: ws, DenyWrite: []string{sd}, DenyRead: []string{sd}, AllowRead: []string{filepath.Join(sd, "skills")}}
	for _, p := range []string{".THREADS3/server.token", ".Threads3/server.token", ".threads3/SERVER.TOKEN", strings.Replace(sd, ".threads3", ".THREADS3", 1) + "/server.token", strings.ToUpper(sd) + "/server.token"} {
		if out, err := runSB(t, s, "bash", "-c", "cat '"+p+"'"); err == nil || strings.Contains(out, "SECRET") {
			t.Errorf("cat %s: %v %q", p, err, out)
		}
		if out, err := runSB(t, s, "bash", "-c", "echo x > '"+p+"'"); err == nil {
			t.Errorf("write %s succeeded: %q", p, out)
		}
	}
	if out, err := runSB(t, s, "bash", "-c", "bash .THREADS3/SKILLS/run.sh"); err != nil || !strings.Contains(out, "skill-ran") {
		t.Errorf("skills via a case variant: %v %q", err, out)
	}
	if b, _ := os.ReadFile(filepath.Join(sd, "server.token")); string(b) != "SECRET" {
		t.Fatalf("token changed: %q", b)
	}
}

func TestBwrapResolverArgsForSymlinkTarget(t *testing.T) {
	// filepath.EvalSymlinks in the implementation returns the operating
	// system's canonical target. macOS test temporary directories begin under
	// /var but canonically live under /private/var, so canonicalize the root
	// before deriving expectations rather than testing one spelling on Linux
	// and another on macOS.
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "run", "systemd", "resolve", "stub-resolv.conf")
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("nameserver 127.0.0.53\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "etc", "resolv.conf")
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(bwrapResolverArgsFor(link), " ")
	for _, want := range []string{"--dir " + filepath.Join(root, "run"), "--dir " + filepath.Join(root, "run", "systemd"), "--ro-bind " + target + " " + target} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in %q", want, got)
		}
	}
	if shallow, deep := strings.Index(got, "--dir "+filepath.Join(root, "run")), strings.Index(got, "--dir "+filepath.Join(root, "run", "systemd")); shallow < 0 || deep < shallow {
		t.Fatalf("parent directories out of order: %q", got)
	}
	if got := bwrapResolverArgsFor(filepath.Join(root, "missing")); len(got) != 0 {
		t.Fatalf("missing resolver produced mounts: %v", got)
	}
}

func TestBwrapNetworkedRestrictedReadsPreserveHostResolver(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires bwrap")
	}
	impl := Default()
	if !impl.Available() {
		t.Skip("bwrap unavailable")
	}
	target, err := filepath.EvalSymlinks("/etc/resolv.conf")
	if err != nil || target == "/etc/resolv.conf" || underAny(target, bwrapSystemDirs) {
		t.Skip("host resolver is not a symlink outside the restricted system roots")
	}
	cmd, err := impl.Wrap(context.Background(), Spec{
		Mode: ModeWorkspaceWrite, Workspace: t.TempDir(),
		RestrictReads: true, Network: true,
	}, []string{"bash", "-c", "cat /etc/resolv.conf >/dev/null && echo resolver-readable"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "resolver-readable") {
		t.Fatalf("resolver unavailable in restricted networked bwrap: %v %q", err, out)
	}
}
