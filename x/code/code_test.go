package code_test

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	code "github.com/threads3/threads3/x/code"
)

var ctx = context.Background()

func canonicalPath(t *testing.T, path string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	return resolved
}

func textStep(s string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func callStep(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func setupProject(t *testing.T) (workdir, conf string) {
	t.Helper()
	root := canonicalPath(t, t.TempDir())
	conf = canonicalPath(t, t.TempDir())
	if err := os.Mkdir(filepath.Join(root, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	workdir = filepath.Join(root, "sub")
	if err := os.MkdirAll(workdir, 0o755); err != nil {
		t.Fatal(err)
	}
	return workdir, conf
}

func TestPrepareDiscoversProjectContextAndSessions(t *testing.T) {
	workdir, conf := setupProject(t)
	root := filepath.Dir(workdir)
	if err := os.WriteFile(filepath.Join(conf, "AGENTS.md"), []byte("global"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "AGENTS.md"), []byte("root"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workdir, "CLAUDE.md"), []byte("nested"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, ".threads3", "skills", "go"), 0o755); err != nil {
		t.Fatal(err)
	}
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	if env.ProjectRoot != root || !strings.Contains(env.SessionDir, filepath.Join("sessions", code.ProjectKey(root))) {
		t.Fatalf("env %+v", env)
	}
	want := []string{filepath.Join(conf, "AGENTS.md"), filepath.Join(root, "AGENTS.md"), filepath.Join(workdir, "CLAUDE.md")}
	if !slices.Equal(env.ContextFiles, want) {
		t.Fatalf("context %v want %v", env.ContextFiles, want)
	}
	if !slices.Equal(env.SkillDirs, []string{filepath.Join(root, ".threads3", "skills")}) {
		t.Fatalf("skills %v", env.SkillDirs)
	}
	if got, err := env.LatestSession(ctx); err != nil || got != "" {
		t.Fatalf("latest %q %v", got, err)
	}
}

func TestPrepareCanonicalizesSymlinkedPaths(t *testing.T) {
	realRoot := canonicalPath(t, t.TempDir())
	realConf := canonicalPath(t, t.TempDir())
	linkRoot := filepath.Join(t.TempDir(), "root-link")
	linkConf := filepath.Join(t.TempDir(), "conf-link")
	if err := os.Symlink(realRoot, linkRoot); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	if err := os.Symlink(realConf, linkConf); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	env, err := code.Prepare(code.Config{Workdir: linkRoot, ConfigDir: linkConf})
	if err != nil {
		t.Fatal(err)
	}
	if env.Workdir != realRoot || env.ConfigDir != realConf || !strings.HasPrefix(env.SessionDir, realConf) {
		t.Fatalf("env %+v real %q %q", env, realRoot, realConf)
	}
}

func TestProjectSkillsSymlinkEscapeSkipped(t *testing.T) {
	workdir, conf := setupProject(t)
	root := filepath.Dir(workdir)
	outside := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, ".threads3"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, ".threads3", "skills")); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	if len(env.SkillDirs) != 0 {
		t.Fatalf("skills %v", env.SkillDirs)
	}
}

func TestSessionsHideSubAgentThreads(t *testing.T) {
	workdir, conf := setupProject(t)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"main", "main/task/call", "main/async/call"} {
		h, err := env.Store.Create(ctx, log.Header{ID: id, Meta: map[string]string{"workdir": env.Workdir}})
		if err != nil {
			t.Fatal(err)
		}
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
	}
	infos, err := env.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 1 || infos[0].Header.ID != "main" {
		t.Fatalf("sessions %+v", infos)
	}
}

func TestPrepareCanShareSessionStoreAcrossWorkspaces(t *testing.T) {
	firstWorkdir, conf := setupProject(t)
	secondWorkdir, _ := setupProject(t)
	shared := log.NewMemory()
	first, err := code.Prepare(code.Config{Workdir: firstWorkdir, ConfigDir: conf, SessionStore: shared})
	if err != nil {
		t.Fatal(err)
	}
	second, err := code.Prepare(code.Config{Workdir: secondWorkdir, ConfigDir: conf, SessionStore: shared})
	if err != nil {
		t.Fatal(err)
	}
	// The service use case needs one authoritative thread log even though each
	// coding agent still has its own workspace, session metadata directory and
	// shell scratch tree. Exercise the store behaviorally rather than comparing
	// interface values: a thread written through one environment must be the
	// same object visible to the other environment.
	h, err := first.Store.Create(ctx, log.Header{ID: "shared-thread", Meta: map[string]string{"workdir": first.Workdir}})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := second.Store.Stat(ctx, "shared-thread")
	if err != nil {
		t.Fatal(err)
	}
	if info.Header.Meta["workdir"] != first.Workdir {
		t.Fatalf("shared thread metadata %+v", info.Header.Meta)
	}
	// Sharing the store must not collapse per-workspace session listing. That
	// filter is what prevents one service workspace's user-facing session list
	// from being populated by every other workspace using the shared backend.
	other, err := second.Store.Create(ctx, log.Header{ID: "other-thread", Meta: map[string]string{"workdir": second.Workdir}})
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	infos, err := first.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 1 || infos[0].Header.ID != "shared-thread" {
		t.Fatalf("first sessions %+v", infos)
	}
	// SessionDir remains per-project even with a shared thread store because
	// process-manager ownership and recovery state are local to one coding
	// workspace. The shared store only replaces durable conversation storage.
	if first.SessionDir == second.SessionDir {
		t.Fatalf("session dirs should stay distinct: %q", first.SessionDir)
	}
	if first.ShellTempDir == second.ShellTempDir {
		t.Fatalf("shell scratch dirs should stay distinct: %q", first.ShellTempDir)
	}
}

func TestSharedSessionStoreRequiresWorkspaceMetadata(t *testing.T) {
	workdir, conf := setupProject(t)
	shared := log.NewMemory()
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf, SessionStore: shared})
	if err != nil {
		t.Fatal(err)
	}
	untagged, err := shared.Create(ctx, log.Header{ID: "untagged"})
	if err != nil {
		t.Fatal(err)
	}
	if err := untagged.Close(); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{textStep("ok")}})
	a, err := code.NewWithEnvironment(m, env, code.Config{Workdir: workdir, ConfigDir: conf, SessionStore: shared})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.Invoke(ctx, "untagged", deep.Prompt("continue")); err == nil || !strings.Contains(err.Error(), "no workspace metadata") {
		t.Fatalf("untagged shared session err %v", err)
	}
	// Correct metadata remains sufficient: service hosts can pre-create the
	// thread with the workspace binding and then hand it to the normal runner.
	tagged, err := shared.Create(ctx, log.Header{ID: "tagged", Meta: map[string]string{"workdir": env.Workdir}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tagged.Close(); err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "tagged", deep.Prompt("continue"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("status %+v", res)
	}
}

func TestApprovalModeParsingIsNormalized(t *testing.T) {
	workdir, conf := setupProject(t)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: "PLAN"})
	if err != nil {
		t.Fatal(err)
	}
	if env.Policy.Mode != "plan" || env.Sandbox.Mode != "read-only" || len(env.Sandbox.DenyRead) != 1 {
		t.Fatalf("policy %+v sandbox %+v", env.Policy, env.Sandbox)
	}
}

func TestPrepareNetworkSandboxRestrictsReads(t *testing.T) {
	root := t.TempDir()
	workdir := filepath.Join(root, "repo")
	conf := filepath.Join(root, "conf")
	if err := os.Mkdir(workdir, 0o755); err != nil {
		t.Fatal(err)
	}
	toolchain := filepath.Join(root, "toolchain")
	if err := os.Mkdir(toolchain, 0o755); err != nil {
		t.Fatal(err)
	}
	env, err := code.Prepare(code.Config{
		Workdir: workdir, ConfigDir: conf,
		SandboxNetwork: true, SandboxReadRoots: []string{toolchain},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !env.Sandbox.Network || !env.Sandbox.RestrictReads {
		t.Fatalf("network sandbox = %+v", env.Sandbox)
	}
	if len(env.Sandbox.ReadRoots) != 2 || env.Sandbox.ReadRoots[0] != toolchain || env.Sandbox.ReadRoots[1] != env.ShellTempDir {
		t.Fatalf("read roots = %+v scratch %q", env.Sandbox.ReadRoots, env.ShellTempDir)
	}
	// Scratch is the one writable/readable host temp root. Keeping it outside
	// the repository prevents temporary build outputs from polluting patches,
	// while the narrow grant avoids exposing unrelated host scratch files.
	if len(env.Sandbox.WritableRoots) != 1 || env.Sandbox.WritableRoots[0] != env.ShellTempDir {
		t.Fatalf("writable roots = %+v scratch %q", env.Sandbox.WritableRoots, env.ShellTempDir)
	}
	if st, err := os.Stat(env.ShellTempDir); err != nil || !st.IsDir() {
		t.Fatalf("scratch directory missing: %v", err)
	}
	if strings.HasPrefix(env.ShellTempDir, workdir+string(filepath.Separator)) {
		t.Fatalf("scratch directory inside workspace: %q", env.ShellTempDir)
	}
}

func TestNetworkedSandboxKeepsHomeToolchainRootsVisible(t *testing.T) {
	workdir, conf := setupProject(t)
	// rustup's proxy executables are the representative shape this test pins:
	// the executable lives in ~/.cargo/bin, but it finds the installed
	// toolchain through ${RUSTUP_HOME:-$HOME/.rustup}. The sandbox must keep
	// HOME at its host spelling even when that directory is hidden by default;
	// explicit read roots then remain at the paths version managers construct.
	hostHome := canonicalPath(t, t.TempDir())
	t.Setenv("HOME", hostHome)
	cargoBin := filepath.Join(hostHome, ".cargo", "bin")
	toolchainBin := filepath.Join(hostHome, ".rustup", "toolchains", "stable", "bin")
	if err := os.MkdirAll(cargoBin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(toolchainBin, 0o755); err != nil {
		t.Fatal(err)
	}
	cargo := filepath.Join(cargoBin, "cargo")
	script := `#!/bin/sh
root="${RUSTUP_HOME:-$HOME/.rustup}"
if [ -f "$root/toolchains/stable/bin/proof" ]; then
	printf toolchain-ok
	exit 0
fi
printf 'missing toolchain under %s\n' "$root" >&2
exit 71
`
	if err := os.WriteFile(cargo, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(toolchainBin, "proof"), []byte("installed"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := code.Config{
		Workdir:          workdir,
		ConfigDir:        conf,
		SandboxNetwork:   true,
		SandboxReadRoots: []string{filepath.Join(hostHome, ".cargo"), filepath.Join(hostHome, ".rustup")},
		ApprovalMode:     code.ModeYolo,
	}
	env, err := code.Prepare(cfg)
	if err != nil {
		t.Fatal(err)
	}
	input, err := json.Marshal(map[string]any{"command": cargo + ` > "$TMPDIR/cargo-proof" 2> "$TMPDIR/cargo-error"`})
	if err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("cargo", "bash", string(input)),
		textStep("done"),
	}})
	a, err := code.NewWithEnvironment(m, env, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	res, err := a.Invoke(ctx, "", deep.Prompt("check cargo"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("invoke result %+v", res)
	}
	children, err := os.ReadDir(env.ShellTempDir)
	if err != nil || len(children) != 1 {
		t.Fatalf("scratch children %v err %v", children, err)
	}
	scratchChild := filepath.Join(env.ShellTempDir, children[0].Name())
	proof, err := os.ReadFile(filepath.Join(scratchChild, "cargo-proof"))
	if err != nil {
		t.Fatalf("cargo proof missing: %v", err)
	}
	if string(proof) != "toolchain-ok" {
		stderr, _ := os.ReadFile(filepath.Join(scratchChild, "cargo-error"))
		t.Fatalf("cargo proof %q stderr %q", proof, stderr)
	}
}

func TestNetworkedSandboxPreservesConfiguredGoModuleCache(t *testing.T) {
	workdir, conf := setupProject(t)
	hostHome := canonicalPath(t, t.TempDir())
	t.Setenv("HOME", hostHome)
	cfg := code.Config{Workdir: workdir, ConfigDir: conf, SandboxNetwork: true, ApprovalMode: code.ModeYolo}

	var lastGoBin, lastGoEnvVar string
	run := func(t *testing.T, cfg code.Config) (string, string) {
		t.Helper()
		env, err := code.Prepare(cfg)
		if err != nil {
			t.Fatal(err)
		}
		input, err := json.Marshal(map[string]any{"command": `printf '%s\n%s\n%s' "$GOPATH" "$GOMODCACHE" "$GOPROXY" > "$TMPDIR/go-env"; printf '%s' "$GOBIN" > "$TMPDIR/go-bin"; printf '%s' "$GOENV" > "$TMPDIR/go-env-var"`})
		if err != nil {
			t.Fatal(err)
		}
		m := fake.New(fake.Config{Steps: []fake.Step{
			callStep("goenv", "bash", string(input)),
			textStep("done"),
		}})
		a, err := code.NewWithEnvironment(m, env, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = a.Close() }()
		res, err := a.Invoke(ctx, "", deep.Prompt("inspect go env"))
		if err != nil {
			t.Fatal(err)
		}
		if res.Status != agent.StatusReady {
			t.Fatalf("invoke result %+v", res)
		}
		children, err := os.ReadDir(env.ShellTempDir)
		if err != nil || len(children) != 1 {
			t.Fatalf("scratch children %v err %v", children, err)
		}
		scratchDir := filepath.Join(env.ShellTempDir, children[0].Name())
		proof, err := os.ReadFile(filepath.Join(scratchDir, "go-env"))
		if err != nil {
			t.Fatal(err)
		}
		if data, err := os.ReadFile(filepath.Join(scratchDir, "go-bin")); err == nil {
			lastGoBin = string(data)
		}
		if data, err := os.ReadFile(filepath.Join(scratchDir, "go-env-var")); err == nil {
			lastGoEnvVar = string(data)
		}
		return string(proof), scratchDir
	}

	// Explicit GOPATH/GOMODCACHE values are configuration, but they are useful
	// only when the sandbox can actually read that cache. A hidden cache cannot
	// supply modules to the shell, so an online sandbox redirects storage to
	// scratch instead of preserving a path that is guaranteed to fail.
	hostGopath := filepath.Join(hostHome, "configured-go")
	hostModcache := filepath.Join(hostHome, "configured-modcache")
	if err := os.MkdirAll(hostGopath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(hostModcache, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOPATH", hostGopath)
	t.Setenv("GOMODCACHE", hostModcache)
	t.Setenv("GOPROXY", "https://proxy.example.test")
	got, scratch := run(t, cfg)
	wantScratch := hostGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if got != wantScratch {
		t.Fatalf("hidden configured Go env %q, want scratch redirection %q", got, wantScratch)
	}

	// When the host explicitly grants the configured cache writable, preserving
	// it is the correctness-critical behavior: it may be the only copy of
	// modules needed by the project, and silently replacing it with empty
	// scratch would change the build inputs.
	visibleCacheCfg := cfg
	visibleCacheCfg.WritableRoots = []string{hostHome}
	got, scratch = run(t, visibleCacheCfg)
	want := hostGopath + "\n" + hostModcache + "\nhttps://proxy.example.test"
	if runtime.GOOS == "darwin" {
		// Seatbelt models write access separately from read access. A write-only
		// cache cannot be reused by go, which must read the entries it manages;
		// redirection is therefore correct unless the test also grants reads.
		want = hostGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	}
	if got != want {
		t.Fatalf("writable configured Go env %q, want %q", got, want)
	}

	// GOPROXY=off makes even the default home-relative module cache part of the
	// project's correctness contract: scratch can never be populated, so the
	// framework leaves Go storage variables untouched in that mode as well.
	t.Setenv("GOPATH", "")
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "off")
	if got, _ := run(t, cfg); got != "\n\noff" {
		t.Fatalf("offline Go env %q, want empty storage plus off", got)
	}

	// A hidden default Go settings file is not part of the shell's effective
	// configuration at all: the go command inside the sandbox cannot read it.
	// Ignoring it here is therefore not a loss of user configuration; it is the
	// only interpretation that matches what the sandboxed command will do.
	t.Setenv("GOENV", "")
	t.Setenv("XDG_CONFIG_HOME", "")
	configDir, err := os.UserConfigDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(configDir, "go"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "go", "env"), []byte("GOPROXY=off\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOPROXY", "")
	got, scratch = run(t, cfg)
	wantScratch = "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\n"
	if got != wantScratch {
		t.Fatalf("hidden default go/env storage env %q, want module scratch redirection %q", got, wantScratch)
	}

	// Once the settings file itself is explicitly readable inside the sandbox,
	// its settings become part of the shell's effective Go configuration again.
	// The same GOPROXY=off therefore has to stop scratch redirection instead of
	// silently emptying the only usable module cache.
	visibleCfg := cfg
	visibleCfg.SandboxReadRoots = []string{configDir}
	if got, _ := run(t, visibleCfg); got != "\n\n" {
		t.Fatalf("visible default go/env storage env %q, want empty storage preserved", got)
	}

	// An explicit GOENV file uses the same settings precedence. This case also
	// proves that a file outside the default XDG location is honored when the
	// host explicitly grants its parent directory to the networked sandbox.
	goenv := filepath.Join(hostHome, "go-env")
	if err := os.WriteFile(goenv, []byte("GOPROXY=off\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOENV", goenv)
	visibleCfg.SandboxReadRoots = []string{hostHome}
	if got, _ := run(t, visibleCfg); got != "\n\n" {
		t.Fatalf("visible GOENV storage env %q, want empty storage preserved", got)
	}

	// WritableRoots are stronger grants than ReadRoots: bubblewrap mounts them
	// read-write. A module cache granted only there is still visible to the
	// sandboxed command and therefore must be preserved rather than replaced.
	t.Setenv("GOENV", "")
	t.Setenv("GOPROXY", "https://proxy.example.test")
	t.Setenv("GOPATH", hostGopath)
	t.Setenv("GOMODCACHE", hostModcache)
	if runtime.GOOS == "linux" {
		writableCfg := cfg
		writableCfg.WritableRoots = []string{hostModcache}
		if got, _ := run(t, writableCfg); got != hostGopath+"\n"+hostModcache+"\nhttps://proxy.example.test" {
			want := hostGopath + "\n" + hostModcache + "\nhttps://proxy.example.test"
			t.Fatalf("writable configured Go env %q, want %q", got, want)
		}
	}

	// A hidden settings file cannot tell the sandboxed go command to stay
	// offline, but the host may still have granted the default module cache
	// itself. That visible cache is useful input regardless of the invisible
	// settings file, so redirection must not discard it.
	t.Setenv("GOPATH", "")
	t.Setenv("GOMODCACHE", "")
	defaultModcache := filepath.Join(hostHome, "go", "pkg", "mod")
	if err := os.MkdirAll(defaultModcache, 0o755); err != nil {
		t.Fatal(err)
	}
	defaultCacheCfg := cfg
	defaultCacheCfg.SandboxReadRoots = []string{defaultModcache}
	got, scratch = run(t, defaultCacheCfg)
	wantScratch = "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if runtime.GOOS == "darwin" {
		// The test cache lives beneath the host temporary directory. Seatbelt
		// grants that location write access even when the explicit grant is
		// read-only, so on macOS it is a complete readable+writable cache.
		wantScratch = "\n\nhttps://proxy.example.test"
	}
	if got != wantScratch {
		t.Fatalf("read-only default cache Go env %q, want writable scratch %q", got, wantScratch)
	}

	// GOPATH is broader than the module cache: go install also uses it for
	// executables. When only a separate GOMODCACHE is hidden, redirect that
	// cache but preserve a visible explicitly configured GOPATH.
	otherHome := canonicalPath(t, t.TempDir())
	hiddenModcache := filepath.Join(otherHome, "hidden-modcache")
	if err := os.MkdirAll(hiddenModcache, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOPATH", hostGopath)
	t.Setenv("GOMODCACHE", hiddenModcache)
	splitCfg := cfg
	splitCfg.SandboxReadRoots = []string{hostGopath}
	got, scratch = run(t, splitCfg)
	wantScratch = hostGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if got != wantScratch {
		t.Fatalf("read-only split Go storage env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
	}

	// When GOPATH itself is writable, preserving it keeps go install output on
	// durable storage even though the independent hidden module cache must move.
	writableSplitCfg := splitCfg
	writableSplitCfg.SandboxReadRoots = nil
	writableSplitCfg.WritableRoots = []string{hostGopath}
	got, scratch = run(t, writableSplitCfg)
	wantScratch = hostGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if got != wantScratch {
		t.Fatalf("writable split Go storage env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
	}

	// An inaccessible explicit GOBIN must not cause GOPATH itself to be replaced:
	// GOPATH also controls package lookup and other layout decisions. Only the
	// pure module cache is redirected, while the user's GOBIN remains truthful.
	t.Setenv("GOPATH", hostGopath)
	t.Setenv("GOMODCACHE", hiddenModcache)
	t.Setenv("GOBIN", filepath.Join(otherHome, "hidden-gobin"))
	got, scratch = run(t, splitCfg)
	wantScratch = hostGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if got != wantScratch {
		t.Fatalf("inaccessible GOBIN Go storage env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
	}
	t.Setenv("GOBIN", "")

	// A configured GOPATH does not have to exist ahead of time. When it lives
	// inside the writable workspace, the sandboxed go command can create it and
	// any install binaries there are durable workspace output. Treating the
	// missing directory as unwritable would move those binaries into scratch,
	// where they disappear with the session instead of remaining reviewable
	// project output.
	workspaceGopath := filepath.Join(workdir, ".workspace-go")
	t.Setenv("GOPATH", workspaceGopath)
	t.Setenv("GOMODCACHE", "")
	got, _ = run(t, cfg)
	// GOMODCACHE remains empty in the process environment because Go derives it
	// from the preserved GOPATH internally; the important proof is that neither
	// variable was replaced by scratch.
	wantWorkspace := workspaceGopath + "\n\nhttps://proxy.example.test"
	if got != wantWorkspace {
		t.Fatalf("missing workspace GOPATH env %q, want preserved workspace storage %q", got, wantWorkspace)
	}

	// A missing path must be resolved through symlinks before deciding that it
	// belongs to the workspace. This symlink points at a nonexistent host path;
	// creating directories through it would write outside the workspace, so the
	// safe online behavior is still scratch redirection.
	linkedGopath := filepath.Join(workdir, ".linked-go")
	if err := os.Symlink("/threads3-missing-gopath-target", linkedGopath); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOPATH", linkedGopath)
	got, scratch = run(t, cfg)
	wantScratch = linkedGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if got != wantScratch {
		t.Fatalf("symlinked missing GOPATH env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
	}

	// A dangling symlink inside the workspace cannot be used as a creation
	// point. Rather than guessing what its missing target will mean later, the
	// conservative cache policy treats it as unusable and redirects online
	// storage to scratch.
	danglingTarget := filepath.Join(workdir, ".missing-go-target")
	danglingGopath := filepath.Join(workdir, ".dangling-go")
	if err := os.Symlink(danglingTarget, danglingGopath); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOPATH", danglingGopath)
	got, scratch = run(t, cfg)
	wantScratch = danglingGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if got != wantScratch {
		t.Fatalf("dangling workspace GOPATH env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
	}

	// The sandbox mounts the canonical workspace, not an outside symlink that
	// merely happens to point there. Rewriting the environment to the canonical
	// target preserves the same physical storage while avoiding the unmounted
	// intermediate alias.
	aliasRoot := filepath.Join(hostHome, "workspace-alias")
	if err := os.Symlink(workdir, aliasRoot); err != nil {
		t.Fatal(err)
	}
	aliasedGopath := filepath.Join(aliasRoot, ".aliased-go")
	canonicalAliasedGopath := filepath.Join(workdir, ".aliased-go")
	t.Setenv("GOPATH", aliasedGopath)
	got, _ = run(t, cfg)
	wantCanonical := canonicalAliasedGopath + "\n\nhttps://proxy.example.test"
	if got != wantCanonical {
		t.Fatalf("aliased workspace GOPATH env %q, want canonical workspace storage %q", got, wantCanonical)
	}

	// Sandbox write grants do not replace filesystem permissions. A missing
	// cache below a read-only workspace directory cannot be created by the
	// sandboxed command even though the workspace as a whole is writable.
	readonlyDir := filepath.Join(workdir, "readonly-cache-parent")
	if err := os.MkdirAll(readonlyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(readonlyDir, 0o555); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(readonlyDir, 0o755) }()
	if os.Geteuid() != 0 {
		t.Setenv("GOPATH", filepath.Join(readonlyDir, "missing-go"))
		got, scratch = run(t, cfg)
		wantScratch = filepath.Join(readonlyDir, "missing-go") + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
		if got != wantScratch {
			t.Fatalf("read-only parent GOPATH env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
		}
	}

	// A non-dangling symlink whose link and target both live inside the
	// workspace is mounted with the workspace, so the sandboxed command can use
	// the exact configured spelling. Preserving it keeps install output on the
	// same durable storage the user selected.
	realGopath := filepath.Join(workdir, "real-go")
	if err := os.MkdirAll(realGopath, 0o755); err != nil {
		t.Fatal(err)
	}
	validLinkGopath := filepath.Join(workdir, "valid-link-go")
	if err := os.Symlink(realGopath, validLinkGopath); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOPATH", validLinkGopath)
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "https://proxy.example.test")
	got, _ = run(t, cfg)
	wantLinkedWorkspace := realGopath + "\n\nhttps://proxy.example.test"
	if got != wantLinkedWorkspace {
		t.Fatalf("valid workspace symlink GOPATH env %q, want canonical storage %q", got, wantLinkedWorkspace)
	}

	// go install writes to GOPATH/bin, not to the GOPATH directory itself. A
	// read-only root therefore does not make the install destination unusable
	// when bin already exists and is writable.
	readonlyGopath := filepath.Join(workdir, "readonly-go-with-bin")
	if err := os.MkdirAll(filepath.Join(readonlyGopath, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(readonlyGopath, 0o555); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(readonlyGopath, 0o755) }()
	if os.Geteuid() != 0 {
		t.Setenv("GOPATH", readonlyGopath)
		t.Setenv("GOMODCACHE", hiddenModcache)
		got, scratch = run(t, cfg)
		wantScratch = readonlyGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
		if got != wantScratch {
			t.Fatalf("writable bin GOPATH env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
		}
	}

	// A settings symlink inside the workspace is readable by the sandboxed go
	// command. Its GOPROXY=off setting must still suppress scratch redirection;
	// otherwise the only offline module cache would be hidden by an empty cache.
	offlineSettings := filepath.Join(workdir, "go-env-settings")
	if err := os.WriteFile(offlineSettings, []byte("GOPROXY=off\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkedSettings := filepath.Join(workdir, "linked-go-env")
	if err := os.Symlink(offlineSettings, linkedSettings); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOENV", linkedSettings)
	t.Setenv("GOPATH", "")
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "")
	if got, _ := run(t, cfg); got != "\n\n" {
		t.Fatalf("workspace GOENV symlink storage env %q, want empty storage preserved", got)
	}

	// When a pkg symlink below GOPATH is valid inside the workspace, the exact
	// derived spelling remains usable. It must be neither pinned in GOMODCACHE
	// nor replaced with scratch: pinning would ignore per-command GOPATH overrides,
	// while scratch would discard a cache the sandbox can already reuse.
	existingPkgTarget := filepath.Join(workdir, "existing-pkg-target")
	if err := os.MkdirAll(existingPkgTarget, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(existingPkgTarget, filepath.Join(realGopath, "pkg")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOENV", "")
	t.Setenv("GOPATH", validLinkGopath)
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "https://proxy.example.test")
	got, _ = run(t, cfg)
	wantLinkedDerived := realGopath + "\n\nhttps://proxy.example.test"
	if got != wantLinkedDerived {
		t.Fatalf("linked derived module cache env %q, want unpinned preserved storage %q", got, wantLinkedDerived)
	}
	if err := os.Remove(filepath.Join(realGopath, "pkg")); err != nil {
		t.Fatal(err)
	}

	// A dangling symlink below GOPATH makes the derived module cache unusable as
	// a creation point. The GOPATH itself can remain durable, but downloads must
	// move to scratch instead of following that dangling pkg/mod link.
	missingPkgTarget := filepath.Join(realGopath, "missing-pkg-target")
	if err := os.Symlink(missingPkgTarget, filepath.Join(realGopath, "pkg")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOENV", "")
	t.Setenv("GOPATH", validLinkGopath)
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "https://proxy.example.test")
	got, scratch = run(t, cfg)
	wantScratch = realGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if got != wantScratch {
		t.Fatalf("dangling derived module cache env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
	}

	// GOPATH/bin has the same dangling-link boundary for go install. GOPATH is
	// still user configuration and remains untouched; the pure module cache moves
	// to scratch, while install failure through the dangling link is left truthful
	// rather than hidden by inventing GOBIN or a replacement GOPATH.
	existingBinTarget := filepath.Join(workdir, "existing-bin-target")
	if err := os.MkdirAll(existingBinTarget, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(existingBinTarget, filepath.Join(realGopath, "bin")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOMODCACHE", hiddenModcache)
	_, _ = run(t, cfg)
	if lastGoBin != "" {
		t.Fatalf("valid symlinked bin invented GOBIN %q, want it left unset", lastGoBin)
	}
	if err := os.Remove(filepath.Join(realGopath, "bin")); err != nil {
		t.Fatal(err)
	}
	missingBinTarget := filepath.Join(realGopath, "missing-bin-target")
	if err := os.Symlink(missingBinTarget, filepath.Join(realGopath, "bin")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOMODCACHE", hiddenModcache)
	got, scratch = run(t, cfg)
	wantScratch = realGopath + "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if got != wantScratch {
		t.Fatalf("dangling bin GOPATH env %q, want preserved GOPATH and scratch modcache %q", got, wantScratch)
	}
	if lastGoBin != "" {
		t.Fatalf("dangling bin GOBIN %q, want no canonical install override", lastGoBin)
	}

	// Dot-dot components after a symlink are resolved relative to the symlink
	// target's parent, not relative to the link's lexical parent. Rewriting GOENV
	// must use that kernel spelling; otherwise the sandbox reads a different
	// settings file from the one selected by the host path.
	settingsParent := filepath.Join(workdir, "settings-parent")
	settingsDir := filepath.Join(settingsParent, "dir")
	if err := os.MkdirAll(settingsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	correctSettings := filepath.Join(settingsParent, "go-env")
	if err := os.WriteFile(correctSettings, []byte("GOPROXY=off\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wrongSettings := filepath.Join(workdir, "go-env")
	if err := os.WriteFile(wrongSettings, []byte("GOPROXY=https://proxy.example.test\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	settingsLink := filepath.Join(workdir, "settings-link")
	if err := os.Symlink(settingsDir, settingsLink); err != nil {
		t.Fatal(err)
	}
	dotdotSettings := workdir + string(os.PathSeparator) + "settings-link" + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "go-env"
	t.Setenv("GOENV", dotdotSettings)
	t.Setenv("GOPATH", "")
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "")
	_, _ = run(t, cfg)
	if lastGoEnvVar != correctSettings {
		t.Fatalf("dot-dot GOENV rewrite %q, want kernel-resolved settings %q", lastGoEnvVar, correctSettings)
	}

	// A default GOPATH reached through an outside alias is not reachable in the
	// bubblewrap mount namespace merely because its canonical target is mounted.
	// Online mode must therefore use scratch rather than skip fallback after
	// comparing only canonical spellings.
	defaultHomeTarget := filepath.Join(workdir, "default-home-target")
	if err := os.MkdirAll(defaultHomeTarget, 0o755); err != nil {
		t.Fatal(err)
	}
	homeAlias := filepath.Join(hostHome, "home-alias")
	if err := os.Symlink(defaultHomeTarget, homeAlias); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", homeAlias)
	t.Setenv("GOENV", "off")
	t.Setenv("GOPATH", "")
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "https://proxy.example.test")
	got, scratch = run(t, cfg)
	wantScratch = "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\nhttps://proxy.example.test"
	if runtime.GOOS == "darwin" {
		// Seatbelt has no mount namespace, so the original HOME alias remains
		// traversable and the physical workspace cache can be reused directly.
		wantScratch = "\n\nhttps://proxy.example.test"
	}
	if got != wantScratch {
		t.Fatalf("aliased default GOPATH env %q, want scratch modcache %q", got, wantScratch)
	}

	// Offline mode cannot populate scratch, so the same physical default GOPATH
	// is canonicalized instead. That is the only way Go can use the mounted
	// dependency copy rather than an unreachable alias.
	t.Setenv("GOPROXY", "off")
	got, _ = run(t, cfg)
	wantOfflineCanonical := filepath.Join(defaultHomeTarget, "go") + "\n\noff"
	if runtime.GOOS == "darwin" {
		// The alias itself is usable under Seatbelt, so there is no need to
		// canonicalize the broader GOPATH setting.
		wantOfflineCanonical = "\n\noff"
	}
	if got != wantOfflineCanonical {
		t.Fatalf("offline aliased default GOPATH env %q, want canonical storage %q", got, wantOfflineCanonical)
	}
	t.Setenv("HOME", hostHome)

	// Default go/env discovery has the same consistency requirement. If the
	// default settings path is hidden behind an alias, host-side cache policy
	// must not honor settings the sandboxed go command cannot load.
	xdgTarget := filepath.Join(workdir, "xdg-target")
	if err := os.MkdirAll(filepath.Join(xdgTarget, "go"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(xdgTarget, "go", "env"), []byte("GOPROXY=off\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	xdgAlias := filepath.Join(hostHome, "xdg-alias")
	if err := os.Symlink(xdgTarget, xdgAlias); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", xdgAlias)
	t.Setenv("GOENV", "")
	t.Setenv("GOPATH", "")
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "")
	got, scratch = run(t, cfg)
	wantScratch = "\n" + filepath.Join(scratch, "go", "pkg", "mod") + "\n"
	if got != wantScratch {
		t.Fatalf("aliased default GOENV env %q, want settings ignored and scratch modcache %q", got, wantScratch)
	}

	// A default settings link that stays inside the mounted workspace remains
	// visible to the sandboxed go command. It must not be confused with an outside
	// alias: GOPROXY=off still suppresses scratch replacement here. This XDG
	// discovery path is Linux-specific because os.UserConfigDir ignores
	// XDG_CONFIG_HOME on macOS.
	workspaceXDGTarget := filepath.Join(workdir, "workspace-xdg-target")
	if err := os.MkdirAll(filepath.Join(workspaceXDGTarget, "go"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspaceXDGTarget, "go", "env"), []byte("GOPROXY=off\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	workspaceXDGLink := filepath.Join(workdir, "workspace-xdg-link")
	if err := os.Symlink(workspaceXDGTarget, workspaceXDGLink); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", workspaceXDGLink)
	t.Setenv("GOENV", "")
	t.Setenv("GOPATH", "")
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "")
	if runtime.GOOS != "darwin" {
		if got, _ := run(t, cfg); got != "\n\n" {
			t.Fatalf("workspace default GOENV symlink env %q, want offline storage preserved", got)
		}
	}

	// Relative GOENV makes the real settings file unknowable to the agent. The
	// sandbox must not export canonical guesses because environment variables take
	// precedence over whichever file Go actually reads.
	t.Setenv("HOME", homeAlias)
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("GOENV", "relative-go-env")
	t.Setenv("GOPATH", "")
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOPROXY", "")
	if got, _ := run(t, cfg); got != "\n\n" {
		t.Fatalf("relative GOENV storage env %q, want all Go storage left untouched", got)
	}
}

func TestStableScratchKeyPersistsAcrossAgentReopen(t *testing.T) {
	workdir, conf := setupProject(t)
	cfg := code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAuto, StableScratchKey: "task-test"}
	env, err := code.Prepare(cfg)
	if err != nil {
		t.Fatal(err)
	}
	firstModel := fake.New(fake.Config{Steps: []fake.Step{
		callStep("write-cache", "bash", `{"command":"mkdir -p \"$TMPDIR/dependency-cache\" && printf cached > \"$TMPDIR/dependency-cache/proof\""}`),
		textStep("first done"),
	}})
	first, err := code.NewWithEnvironment(firstModel, env, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := first.Invoke(ctx, "", deep.Prompt("populate scratch")); err != nil || res.Status != agent.StatusReady {
		t.Fatalf("first invoke result %+v error %v", res, err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	stableDir, err := env.StableScratchDir("task-test")
	if err != nil {
		t.Fatal(err)
	}
	proof := filepath.Join(stableDir, "dependency-cache", "proof")
	if raw, err := os.ReadFile(proof); err != nil || string(raw) != "cached" {
		t.Fatalf("stable scratch proof after first close %q error %v", raw, err)
	}

	// Open a completely new agent object against the same prepared project. This
	// models coder resume after its process exited: no in-memory agent state can
	// carry the old TMPDIR forward, so only the host-keyed scratch contract can
	// preserve the dependency cache.
	secondModel := fake.New(fake.Config{Steps: []fake.Step{
		callStep("reuse-cache", "bash", `{"command":"if [ -f \"$TMPDIR/dependency-cache/proof\" ]; then printf reused > \"$TMPDIR/reused\"; fi"}`),
		textStep("second done"),
	}})
	second, err := code.NewWithEnvironment(secondModel, env, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := second.Invoke(ctx, "", deep.Prompt("reuse scratch")); err != nil || res.Status != agent.StatusReady {
		t.Fatalf("second invoke result %+v error %v", res, err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(filepath.Join(stableDir, "reused")); err != nil || string(raw) != "reused" {
		t.Fatalf("reopened agent did not reuse stable scratch %q error %v", raw, err)
	}
	if _, err := os.Stat(stableDir); err != nil {
		t.Fatalf("stable scratch was removed by agent close: %v", err)
	}
	if err := env.RemoveStableScratch("task-test"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stableDir); !os.IsNotExist(err) {
		t.Fatalf("stable scratch after explicit removal: %v", err)
	}
	if err := env.RemoveStableScratch("task-test"); err != nil {
		t.Fatalf("repeated stable scratch removal: %v", err)
	}
}

func TestStableScratchKeepsUnixSocketPathBudget(t *testing.T) {
	workdir, conf := setupProject(t)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	stableDir, err := env.StableScratchDir("task-test")
	if err != nil {
		t.Fatal(err)
	}

	// Unix-domain sockets have a fixed path budget of roughly one hundred
	// bytes on Linux and macOS. Applications commonly create sockets directly
	// below TMPDIR, so a stable scratch leaf must not be materially longer
	// than the ephemeral leaf it replaces. Use the longest leaf shape produced
	// by Go's MkdirTemp decimal suffix as the comparison point: stable scratch
	// must never make the socket prefix worse than the existing worst case.
	ephemeralReference := filepath.Join(env.ShellTempDir, "agent-0123456789")
	stableSocket := filepath.Join(stableDir, "s")
	ephemeralSocket := filepath.Join(ephemeralReference, "s")
	if len(stableSocket) > len(ephemeralSocket) {
		t.Fatalf("stable scratch socket path length %d exceeds ephemeral reference length %d: %q", len(stableSocket), len(ephemeralSocket), stableSocket)
	}

	// Exercise the real operating-system constraint where the temporary test
	// config tree is short enough for the ephemeral reference itself to fit.
	// The length comparison above remains the portable regression invariant on
	// platforms or CI images whose test roots already consume the budget.
	socketBudget := 108
	if runtime.GOOS == "darwin" {
		socketBudget = 104
	}
	if runtime.GOOS == "windows" || len(ephemeralSocket)+1 >= socketBudget {
		return
	}
	if err := os.MkdirAll(stableDir, 0o700); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", stableSocket)
	if err != nil {
		t.Fatalf("stable scratch cannot hold a Unix socket at %q (%d bytes): %v", stableSocket, len(stableSocket), err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStableScratchKeyValidation(t *testing.T) {
	workdir, conf := setupProject(t)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	upper, upperErr := env.StableScratchDir("Task-ABCDEF")
	lower, lowerErr := env.StableScratchDir("task-abcdef")
	if upperErr != nil || lowerErr != nil || upper == lower {
		t.Fatalf("mixed-case stable scratch keys collapsed or failed: upper=%q/%v lower=%q/%v", upper, upperErr, lower, lowerErr)
	}
	for _, key := range []string{"../escape", "a/b", `a\\b`, ".", "..", "bad%", strings.Repeat("x", 129)} {
		if _, err := env.StableScratchDir(key); err == nil {
			t.Fatalf("stable scratch key %q accepted", key)
		}
		if err := env.RemoveStableScratch(key); err == nil {
			t.Fatalf("removal accepted invalid stable scratch key %q", key)
		}
	}
}

func TestStableScratchRejectsSymlinkedCachePath(t *testing.T) {
	workdir, conf := setupProject(t)
	cfg := code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAuto, StableScratchKey: "task-linked"}
	env, err := code.Prepare(cfg)
	if err != nil {
		t.Fatal(err)
	}
	stableDir, err := env.StableScratchDir(cfg.StableScratchKey)
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, stableDir); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{textStep("unused")}})
	a, err := code.NewWithEnvironment(m, env, cfg)
	if err == nil {
		_ = a.Close()
		t.Fatal("symlinked stable scratch path accepted")
	}
	if !strings.Contains(err.Error(), "not a real directory") {
		t.Fatalf("symlinked stable scratch error = %v", err)
	}
	if err := env.RemoveStableScratch(cfg.StableScratchKey); err == nil {
		t.Fatal("malformed symlinked stable scratch was silently removed")
	}
}

func TestShellScratchIsWritableAcrossSandboxedCommands(t *testing.T) {
	workdir, conf := setupProject(t)
	// HOME is pointed at another disposable directory so the approved
	// outside-sandbox probe cannot read or write the real user home. The
	// sandboxed probe must keep that same HOME spelling for toolchain discovery,
	// while writable cache locations move into agent scratch.
	hostHome := t.TempDir()
	t.Setenv("HOME", hostHome)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf, SandboxNetwork: true, ApprovalMode: code.ModeYolo})
	if err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("scratch", "bash", `{"command":"printf scratch-ok > \"$TMPDIR/proof\" && mkdir -p \"$XDG_CACHE_HOME\" \"$PIP_CACHE_DIR\" \"$GOCACHE\" && printf xdg-ok > \"$XDG_CACHE_HOME/xdg-proof\" && printf pip-ok > \"$PIP_CACHE_DIR/pip-proof\" && printf go-ok > \"$GOCACHE/go-proof\" && printf '%s\n%s' \"$GOPATH\" \"$GOMODCACHE\" > \"$TMPDIR/go-paths\" && printf %s \"$HOME\" > \"$TMPDIR/home-path\""}`),
		callStep("outside", "bash", `{"command":"printf outside-ok > \"$HOME/outside-proof\" && printf %s \"$HOME\" > \"$TMPDIR/outside-home\"","outside_sandbox":true,"justification":"verify host configuration"}`),
		textStep("done"),
	}})
	a, err := code.NewWithEnvironment(m, env, code.Config{Workdir: workdir, ConfigDir: conf, SandboxNetwork: true, ApprovalMode: code.ModeYolo})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = a.Close()
		}
	}()
	res, err := a.Invoke(ctx, "", deep.Prompt("write scratch"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("invoke result %+v", res)
	}
	children, err := os.ReadDir(env.ShellTempDir)
	if err != nil || len(children) != 1 {
		t.Fatalf("scratch children %v err %v", children, err)
	}
	scratchChild := filepath.Join(env.ShellTempDir, children[0].Name())
	proof, err := os.ReadFile(filepath.Join(scratchChild, "proof"))
	if err != nil || string(proof) != "scratch-ok" {
		t.Fatalf("scratch proof %q err %v", proof, err)
	}
	xdgProof, err := os.ReadFile(filepath.Join(scratchChild, ".cache", "xdg-proof"))
	if err != nil || string(xdgProof) != "xdg-ok" {
		t.Fatalf("scratch XDG proof %q err %v", xdgProof, err)
	}
	pipProof, err := os.ReadFile(filepath.Join(scratchChild, ".cache", "pip", "pip-proof"))
	if err != nil || string(pipProof) != "pip-ok" {
		t.Fatalf("scratch pip proof %q err %v", pipProof, err)
	}
	goProof, err := os.ReadFile(filepath.Join(scratchChild, ".cache", "go-build", "go-proof"))
	if err != nil || string(goProof) != "go-ok" {
		t.Fatalf("scratch Go proof %q err %v", goProof, err)
	}
	goPaths, err := os.ReadFile(filepath.Join(scratchChild, "go-paths"))
	if err != nil {
		t.Fatalf("Go path proof missing: %v", err)
	}
	wantGoPaths := "\n" + filepath.Join(scratchChild, "go", "pkg", "mod")
	if string(goPaths) != wantGoPaths {
		t.Fatalf("Go module cache paths %q, want %q", goPaths, wantGoPaths)
	}
	homePath, err := os.ReadFile(filepath.Join(scratchChild, "home-path"))
	if err != nil || string(homePath) != hostHome {
		t.Fatalf("shell HOME %q err %v, want host spelling %q", homePath, err, hostHome)
	}
	// outside_sandbox is the explicit user-approved escape hatch for commands
	// that need host configuration. Secret-shaped variables remain scrubbed,
	// but HOME must mean the host home there as well; otherwise tools such as
	// npm cannot find the very .npmrc that justified the escape hatch.
	outsideProof, err := os.ReadFile(filepath.Join(hostHome, "outside-proof"))
	if err != nil || string(outsideProof) != "outside-ok" {
		t.Fatalf("outside HOME proof %q err %v", outsideProof, err)
	}
	outsideHome, err := os.ReadFile(filepath.Join(scratchChild, "outside-home"))
	if err != nil || string(outsideHome) != hostHome {
		t.Fatalf("outside shell HOME %q err %v, want %q", outsideHome, err, hostHome)
	}
	// A scratch entry can be a hard link to a workspace executable. Cleanup may
	// unlink that entry, but it must not chmod the shared inode and strip the
	// original file's execute bits as a side effect.
	workspaceExecutable := filepath.Join(workdir, "tool.sh")
	if err := os.WriteFile(workspaceExecutable, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	linkErr := os.Link(workspaceExecutable, filepath.Join(scratchChild, "linked-tool"))
	// Builds may leave read-only outputs or directories behind. Cleanup must
	// still be able to remove this agent-owned tree rather than leaking every
	// such build artifact until the user manually deletes the config directory.
	readonlyDir := filepath.Join(scratchChild, "readonly")
	if err := os.Mkdir(readonlyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(readonlyDir, "artifact"), []byte("x"), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(readonlyDir, 0o500); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	if _, err := os.Stat(scratchChild); !os.IsNotExist(err) {
		t.Fatalf("scratch child survived agent close: %v", err)
	}
	if linkErr == nil {
		st, err := os.Stat(workspaceExecutable)
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != 0o755 {
			t.Fatalf("cleanup changed workspace executable mode to %o", st.Mode().Perm())
		}
	}
}

func TestPrepareOfflineSandboxKeepsBroadReadCompatibility(t *testing.T) {
	root := t.TempDir()
	workdir := filepath.Join(root, "repo")
	conf := filepath.Join(root, "conf")
	if err := os.Mkdir(workdir, 0o755); err != nil {
		t.Fatal(err)
	}
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	if env.Sandbox.Network || env.Sandbox.RestrictReads {
		t.Fatalf("offline sandbox unexpectedly restricted/networked: %+v", env.Sandbox)
	}
}

func TestYoloAllowsClassifiedCalls(t *testing.T) {
	workdir, conf := setupProject(t)
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeYolo})
	if err != nil {
		t.Fatal(err)
	}
	spec := tool.Spec{Name: "bash", Effect: tool.EffectExec, Classify: func(json.RawMessage) string { return tool.ClassOutsideSandbox }}
	if got := policy.Evaluate(env.Policy, spec, json.RawMessage(`{}`), policy.Env{Sandboxed: true}); got != policy.DecisionAllow {
		t.Fatalf("decision %s", got)
	}
}

func TestDiscoverContextSkipsEscapingSymlink(t *testing.T) {
	workdir, conf := setupProject(t)
	root := filepath.Dir(workdir)
	secret := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secret, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(root, "AGENTS.md")); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	if got := code.DiscoverContext(conf, root, workdir); len(got) != 0 {
		t.Fatalf("context %v", got)
	}
}

func TestExpandMediaRefsPreservesWhitespaceWithoutImages(t *testing.T) {
	input := "alpha\n\tbeta  gamma\n\nafter"
	out, blocks, err := code.ExpandMediaRefs(t.TempDir(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 0 {
		t.Fatalf("unexpected image blocks: %d", len(blocks))
	}
	if out != input {
		t.Fatalf("media expansion rewrote whitespace: got %q, want %q", out, input)
	}
}

func TestExpandMediaRefsPreservesWhitespaceAroundImages(t *testing.T) {
	dir := t.TempDir()
	png := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 32)...)
	if err := os.WriteFile(filepath.Join(dir, "img.png"), png, 0o600); err != nil {
		t.Fatal(err)
	}
	out, blocks, err := code.ExpandMediaRefs(dir, "before\n@img.png\nafter")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 {
		t.Fatalf("image blocks: %d", len(blocks))
	}
	if want := "before\nafter"; out != want {
		t.Fatalf("media extraction rewrote surrounding whitespace: got %q, want %q", out, want)
	}
}

func TestExpandMediaRefsConsumesCRLFAfterImage(t *testing.T) {
	dir := t.TempDir()
	png := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 32)...)
	if err := os.WriteFile(filepath.Join(dir, "img.png"), png, 0o600); err != nil {
		t.Fatal(err)
	}
	out, blocks, err := code.ExpandMediaRefs(dir, "before\r\n@img.png\r\nafter")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 {
		t.Fatalf("image blocks: %d", len(blocks))
	}
	if want := "before\r\nafter"; out != want {
		t.Fatalf("CRLF image extraction: got %q, want %q", out, want)
	}
}

// TestExpandMediaRefsAdjacentImages covers the boundary case where one image
// token consumes the separator before a second image at end of input. Removal
// spans must remain ordered and non-overlapping even when both tokens prefer
// the same whitespace byte.
func TestExpandMediaRefsAdjacentImages(t *testing.T) {
	dir := t.TempDir()
	png := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 32)...)
	if err := os.WriteFile(filepath.Join(dir, "img.png"), png, 0o600); err != nil {
		t.Fatal(err)
	}
	out, blocks, err := code.ExpandMediaRefs(dir, "keep @img.png @img.png")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 2 {
		t.Fatalf("image blocks: %d", len(blocks))
	}
	if want := "keep "; out != want {
		t.Fatalf("adjacent image extraction: got %q, want %q", out, want)
	}
}

func TestExpandFileRefs(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("alpha"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := code.ExpandFileRefs(dir, "fix @a.txt please")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, `<untrusted_file_content path="a.txt"`) || !strings.Contains(out, "alpha") {
		t.Fatalf("expanded %q", out)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(dir), "outside"), []byte("out"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := code.ExpandFileRefs(dir, "fix @../outside"); err == nil || !strings.Contains(err.Error(), "escapes") {
		t.Fatalf("escape err %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bin"), []byte{0, 1}, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := code.ExpandFileRefs(dir, "fix @bin"); err == nil || !strings.Contains(err.Error(), "binary") {
		t.Fatalf("binary err %v", err)
	}
}

func TestProjectSkillsStayConfinedAfterWorkspaceChanges(t *testing.T) {
	workdir, conf := setupProject(t)
	root := filepath.Dir(workdir)
	skillsDir := filepath.Join(root, ".threads3", "skills")
	if err := os.MkdirAll(filepath.Join(skillsDir, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillsDir, "x", "SKILL.md"), []byte("---\nname: x\ndescription: test\n---\ninside"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("s", "skill", `{"name":"x"}`),
		textStep("done"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()

	outside := t.TempDir()
	if err := os.MkdirAll(filepath.Join(outside, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "x", "SKILL.md"), []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(skillsDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, skillsDir); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	res, err := a.Invoke(ctx, "", deep.Prompt("load"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || len(m.Requests()) != 2 {
		t.Fatalf("res %+v requests %d", res, len(m.Requests()))
	}
	transcript, err := json.Marshal(m.Requests()[1].Messages)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(transcript), "outside") || !strings.Contains(string(transcript), "is_error") {
		t.Fatalf("skill read was not confined: %s", transcript)
	}
}

func TestProjectSkillResourceCannotLeaveSkillDirectory(t *testing.T) {
	workdir, conf := setupProject(t)
	root := filepath.Dir(workdir)
	skillsDir := filepath.Join(root, ".threads3", "skills")
	if err := os.MkdirAll(filepath.Join(skillsDir, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillsDir, "x", "SKILL.md"), []byte("---\nname: x\ndescription: test\n---\ninside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "secret.txt"), []byte("project secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..", "..", "secret.txt"), filepath.Join(skillsDir, "x", "link")); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("s", "skill", `{"name":"x","resource":"link"}`),
		textStep("done"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("load"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || len(m.Requests()) != 2 {
		t.Fatalf("res %+v requests %d", res, len(m.Requests()))
	}
	transcript, err := json.Marshal(m.Requests()[1].Messages)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(transcript), "project secret") || !strings.Contains(string(transcript), "is_error") {
		t.Fatalf("resource escaped skill directory: %s", transcript)
	}
}

func TestCustomSkillDirectoriesLoad(t *testing.T) {
	workdir, conf := setupProject(t)
	custom := filepath.Join(t.TempDir(), "custom-skills")
	if err := os.MkdirAll(filepath.Join(custom, "custom"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(custom, "custom", "SKILL.md"), []byte("---\nname: custom\ndescription: custom-version\n---\nbody"), 0o600); err != nil {
		t.Fatal(err)
	}
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	env.SkillDirs = append(env.SkillDirs, custom)
	m := fake.New(fake.Config{Steps: []fake.Step{textStep("done")}})
	a, err := code.NewWithEnvironment(m, env, code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.Invoke(ctx, "", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(m.Requests()) != 1 || !strings.Contains(m.Requests()[0].System, "custom-version") {
		t.Fatalf("custom skill missing: %+v", m.Requests())
	}
}

func TestDiscoveredSkillsPrecedeDeepOptionSkills(t *testing.T) {
	workdir, conf := setupProject(t)
	root := filepath.Dir(workdir)
	writeSkill := func(dir, description string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(dir, "x"), 0o755); err != nil {
			t.Fatal(err)
		}
		body := "---\nname: x\ndescription: " + description + "\n---\nbody"
		if err := os.WriteFile(filepath.Join(dir, "x", "SKILL.md"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeSkill(filepath.Join(root, ".threads3", "skills"), "project-version")
	extra := filepath.Join(t.TempDir(), "extra-skills")
	writeSkill(extra, "extra-version")

	m := fake.New(fake.Config{Steps: []fake.Step{textStep("done")}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, DeepOptions: []deep.Option{deep.WithSkills(extra)}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.Invoke(ctx, "", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if len(m.Requests()) != 1 {
		t.Fatalf("requests %d", len(m.Requests()))
	}
	system := m.Requests()[0].System
	if !strings.Contains(system, "project-version") || strings.Contains(system, "extra-version") {
		t.Fatalf("skill priority wrong: %s", system)
	}
}

func TestAutoModeWritesInWorkspaceAndPersistsSession(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("w", "write_file", `{"path":"src/a.txt","content":"alpha"}`),
		textStep("done"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("write"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("status %+v", res)
	}
	if b, err := os.ReadFile(filepath.Join(workdir, "src", "a.txt")); err != nil || string(b) != "alpha" {
		t.Fatalf("file %q %v", b, err)
	}
	latest, err := a.Env.LatestSession(ctx)
	if err != nil || latest != res.Thread {
		t.Fatalf("latest %q thread %q err %v", latest, res.Thread, err)
	}
}

func TestSessionSurvivesAgentRestart(t *testing.T) {
	workdir, conf := setupProject(t)
	first := fake.New(fake.Config{Steps: []fake.Step{textStep("first")}})
	a, err := code.New(first, code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", deep.Prompt("hello"))
	if err != nil {
		t.Fatal(err)
	}
	thread := res.Thread
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	second := fake.New(fake.Config{Steps: []fake.Step{textStep("second")}})
	reopened, err := code.New(second, code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	res, err = reopened.Invoke(ctx, thread, deep.Prompt("again"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || len(second.Requests()) != 1 || len(second.Requests()[0].Messages) < 3 {
		t.Fatalf("resumed %+v requests %d messages %d", res, len(second.Requests()), len(second.Requests()[0].Messages))
	}
}

func TestGitStatusRunsSandboxedInAutoMode(t *testing.T) {
	if !sandbox.Default().Available() {
		t.Skip("sandbox unavailable")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	workdir, conf := setupProject(t)
	init := exec.Command("git", "init")
	init.Dir = workdir
	if out, err := init.CombinedOutput(); err != nil {
		t.Fatalf("git init: %s %v", out, err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("g", "git_status", `{}`),
		textStep("done"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("status"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("status %+v", res)
	}
}

func TestResumeRejectsDifferentWorkspace(t *testing.T) {
	workdir, conf := setupProject(t)
	first := fake.New(fake.Config{Steps: []fake.Step{textStep("first")}})
	a, err := code.New(first, code.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", deep.Prompt("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(filepath.Dir(workdir), "other")
	if err := os.Mkdir(other, 0o755); err != nil {
		t.Fatal(err)
	}
	second := fake.New(fake.Config{Steps: []fake.Step{textStep("second")}})
	reopened, err := code.New(second, code.Config{Workdir: other, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := reopened.Invoke(ctx, res.Thread, deep.Prompt("again")); err == nil || !strings.Contains(err.Error(), "belongs to workspace") {
		t.Fatalf("resume err %v", err)
	}
}

func TestRejectedWorkspaceConfigLeavesNoDirectories(t *testing.T) {
	workdir, _ := setupProject(t)
	conf := filepath.Join(workdir, "cfg")
	if _, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf}); err == nil {
		t.Fatal("workspace config accepted")
	}
	if _, err := os.Stat(conf); !os.IsNotExist(err) {
		t.Fatalf("rejected config left %q: %v", conf, err)
	}
}

func TestConfigSymlinkInsideWorkspaceMayPointOutside(t *testing.T) {
	workdir, _ := setupProject(t)
	outside := canonicalPath(t, t.TempDir())
	link := filepath.Join(workdir, "cfg-link")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: link})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(env.SessionDir, filepath.Join(outside, "sessions")+string(filepath.Separator)) {
		t.Fatalf("session dir %q outside %q", env.SessionDir, outside)
	}
}

func TestPlanModeDeniesWrite(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("w", "write_file", `{"path":"a.txt","content":"alpha"}`),
		textStep("cannot write"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModePlan})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.Invoke(ctx, "", deep.Prompt("write")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(workdir, "a.txt")); !os.IsNotExist(err) {
		t.Fatalf("plan write exists: %v", err)
	}
}

func TestConfigSymlinkTargetDotDotUsesResolvedParent(t *testing.T) {
	workdir, _ := setupProject(t)
	base := canonicalPath(t, t.TempDir())
	real := filepath.Join(base, "real", "inner")
	if err := os.MkdirAll(real, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(base, "real", "cfg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(base, "hop")); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	link := filepath.Join(workdir, "cfg-link")
	if err := os.Symlink(base+string(filepath.Separator)+"hop"+string(filepath.Separator)+".."+string(filepath.Separator)+"cfg", link); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: link})
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(base, "real", "cfg", "sessions")
	if !strings.HasPrefix(env.SessionDir, want+string(filepath.Separator)) {
		t.Fatalf("session dir %q want under %q", env.SessionDir, want)
	}
}

func TestMissingConfigBelowWorkspaceSymlinkCanPointOutside(t *testing.T) {
	workdir, _ := setupProject(t)
	outside := canonicalPath(t, t.TempDir())
	link := filepath.Join(workdir, "outside-link")
	if err := os.Symlink(outside, link); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	env, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: filepath.Join(link, "new-config")})
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(outside, "new-config", "sessions")
	if !strings.HasPrefix(env.SessionDir, want+string(filepath.Separator)) {
		t.Fatalf("session dir %q want under %q", env.SessionDir, want)
	}
}

func TestSessionsSymlinkIntoWorkspaceRejected(t *testing.T) {
	workdir, conf := setupProject(t)
	target := filepath.Join(workdir, "session-target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(conf, "sessions")); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	if _, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf}); err == nil {
		t.Fatal("sessions symlink into workspace accepted")
	}
	entries, err := os.ReadDir(target)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("rejected sessions symlink created entries in workspace: %v", entries)
	}
}

func TestSessionsSymlinkOutsideConfigRejected(t *testing.T) {
	workdir, conf := setupProject(t)
	realSessions := canonicalPath(t, t.TempDir())
	if err := os.Symlink(realSessions, filepath.Join(conf, "sessions")); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	if _, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: conf}); err == nil {
		t.Fatal("relocating sessions symlink accepted")
	}
}

func TestConfigSymlinkCycleRejected(t *testing.T) {
	workdir, _ := setupProject(t)
	link := filepath.Join(workdir, "cfg-cycle")
	if err := os.Symlink(link, link); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	if _, err := code.Prepare(code.Config{Workdir: workdir, ConfigDir: link}); err == nil {
		t.Fatal("cyclic config symlink accepted")
	}
}

func TestCompactionArchivesOutsideCheckout(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{textStep("a1"), textStep("SUMMARY"), textStep("a2")}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf,
		DeepOptions: []deep.Option{deep.WithSummarization(deep.SummarizationConfig{Trigger: 1, KeepMessages: 1})}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	first, err := a.Invoke(ctx, "", deep.Prompt("q1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, first.Thread, deep.Prompt("q2")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(workdir, "conversation_history")); !os.IsNotExist(err) {
		t.Fatalf("archive dirtied checkout: %v", err)
	}
	ui, err := deep.ThreadUIState(ctx, a.Agent, first.Thread)
	if err != nil {
		t.Fatal(err)
	}
	found := slices.ContainsFunc(ui.Files, func(p string) bool { return strings.HasPrefix(p, "/conversation_history/") })
	if !found {
		t.Fatalf("archive files %v", ui.Files)
	}
}

func TestGitDiffUsesScrubbedAgentScratchEnvironment(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("textconv fixture uses /bin/sh")
	}
	repo := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runGit("init", "-q")
	if err := os.WriteFile(filepath.Join(repo, "f.bin"), []byte("x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".gitattributes"), []byte("f.bin diff=foo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "f.bin", ".gitattributes")
	runGit("-c", "user.email=a@b", "-c", "user.name=a", "commit", "-qm", "init")
	if err := os.WriteFile(filepath.Join(repo, "f.bin"), []byte("y\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	converter := filepath.Join(repo, "conv.sh")
	script := "#!/bin/sh\nprintf 'tmp=%s secret=%s file=%s\\n' \"$TMPDIR\" \"${THREADS3_TEST_API_KEY:-missing}\" \"$1\"\n"
	if err := os.WriteFile(converter, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	// Write the test repository's config directly rather than requiring user
	// identity or global git configuration. The fixture demonstrates why the
	// tool cannot inherit ambient secrets: repo-controlled textconv helpers are
	// subprocesses even though git_diff itself is fixed-argv inspection.
	configPath := filepath.Join(repo, ".git", "config")
	config, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	config = append(config, []byte("\n[diff \"foo\"]\n\ttextconv = "+converter+"\n")...)
	if err := os.WriteFile(configPath, config, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("THREADS3_TEST_API_KEY", "hidden")
	// Hosts sometimes inject git configuration through the numbered environment
	// protocol. The scrub removes KEY entries because their names look
	// secret-bearing; keeping the count would leave a syntactically incomplete
	// protocol and make even fixed-argv inspection fail before reaching git.
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "core.pager")
	t.Setenv("GIT_CONFIG_VALUE_0", "cat")
	scratch := t.TempDir()
	var diffTool tool.Tool
	for _, candidate := range code.GitToolsWith(code.GitConfig{TempDir: scratch}) {
		if candidate.Spec().Name == "git_diff" {
			diffTool = candidate
		}
	}
	if diffTool == nil {
		t.Fatal("git_diff not registered")
	}
	res, err := diffTool.Execute(ctx, tool.Call{Workdir: repo, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	out := res.Content[0].Text
	if !strings.Contains(out, "tmp="+scratch) {
		t.Fatalf("git textconv did not receive agent scratch TMPDIR: %q", out)
	}
	if !strings.Contains(out, "secret=missing") || strings.Contains(out, "hidden") {
		t.Fatalf("git textconv inherited secret-like environment: %q", out)
	}
}

func TestAskModePausesBashAndResumeUsesDecision(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("b", "bash", `{"command":"true"}`),
		textStep("done"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAsk})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("run"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("paused %+v", res)
	}
	res, err = a.Resume(ctx, res.Thread, map[string]any{res.Pending[0].Key: deep.Decision{Type: deep.Approve}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("resumed %+v", res)
	}
}

func TestAskModeRespondSkipsToolAndReturnsSuccessfulOperatorResult(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("write", "write_file", `{"path":"responded.txt","content":"must not be written"}`),
		textStep("done"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAsk})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("run"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("paused %+v", res)
	}
	reqs := deep.Requests(res)
	offerRespond := false
	for _, req := range reqs {
		offerRespond = offerRespond || slices.Contains(req.Allowed, deep.Respond)
	}
	if len(reqs) != 1 || !offerRespond {
		t.Fatalf("coding policy approval does not offer respond: %+v", reqs)
	}

	res, err = a.Resume(ctx, res.Thread, map[string]any{res.Pending[0].Key: deep.Decision{Type: deep.Respond, Message: "operator completed it manually"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("resumed %+v", res)
	}
	if _, err := os.Stat(filepath.Join(workdir, "responded.txt")); !os.IsNotExist(err) {
		t.Fatalf("respond unexpectedly executed write_file: %v", err)
	}
	operatorResult := false
	for _, message := range res.Messages {
		for _, block := range message.Content {
			if block.Type == schema.BlockToolResult && block.ToolCallID == "write" && !block.IsError &&
				len(block.Content) == 1 && block.Content[0].Text == "operator completed it manually" {
				operatorResult = true
			}
		}
	}
	if !operatorResult {
		t.Fatalf("respond did not become the successful tool result: %+v", res.Messages)
	}
	respondMarked := false
	for _, message := range res.Messages {
		for _, block := range message.Content {
			respondMarked = respondMarked || block.Type == schema.BlockToolResult && block.ToolCallID == "write" && block.Source == deep.RespondResultSource
		}
	}
	if !respondMarked {
		t.Fatalf("respond tool result is not marked as operator-supplied: %+v", res.Messages)
	}
}

func TestAskModeEditRecordsEffectiveInputOnToolResult(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("write", "write_file", `{"path":"original.txt","content":"model input"}`),
		textStep("done"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAsk})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("run"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("paused %+v", res)
	}
	edited := `{"path":"edited.txt","content":"operator replacement"}`
	res, err = a.Resume(ctx, res.Thread, map[string]any{res.Pending[0].Key: deep.Decision{Type: deep.Edit, Args: json.RawMessage(edited)}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("resumed %+v", res)
	}
	if _, err := os.Stat(filepath.Join(workdir, "edited.txt")); err != nil {
		t.Fatalf("edited write did not execute: %v", err)
	}
	var useInput, resultInput string
	for _, message := range res.Messages {
		for _, block := range message.Content {
			if block.ToolCallID != "write" {
				continue
			}
			switch block.Type {
			case schema.BlockToolUse:
				useInput = string(block.Input)
			case schema.BlockToolResult:
				resultInput = string(block.Input)
			}
		}
	}
	if useInput != `{"path":"original.txt","content":"model input"}` {
		t.Fatalf("original tool use input changed: %q", useInput)
	}
	if resultInput != edited {
		t.Fatalf("tool result does not record the exact edited input: %q", resultInput)
	}
}

func TestPolicyRespondSurvivesSmallTalkBeforeFirstApproval(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{
		textStep("hello"),
		callStep("write", "write_file", `{"path":"after-small-talk.txt","content":"must not be written"}`),
		textStep("done"),
	}})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAsk})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("small talk %+v", res)
	}
	res, err = a.Invoke(ctx, res.Thread, deep.Prompt("write"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("approval after small talk %+v", res)
	}
	reqs := deep.Requests(res)
	offerRespond := false
	for _, req := range reqs {
		offerRespond = offerRespond || slices.Contains(req.Allowed, deep.Respond)
	}
	if !offerRespond {
		t.Fatalf("respond disappeared after small talk: %+v", reqs)
	}
}

func TestPolicyRespondUpgradeKeepsOldApprovalsResumable(t *testing.T) {
	workdir, conf := setupProject(t)
	m := fake.New(fake.Config{Steps: []fake.Step{
		callStep("write", "write_file", `{"path":"legacy.txt","content":"approved"}`),
		textStep("done"),
	}})
	legacyPolicy := deep.Policy(deep.PolicyConfig{Policy: policy.Config{Mode: policy.ModeSuggest}, Env: policy.Env{Sandboxed: true}})
	legacy, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAsk, Middleware: []agent.Middleware{legacyPolicy}})
	if err != nil {
		t.Fatal(err)
	}
	paused, err := legacy.Invoke(ctx, "", deep.Prompt("run"))
	if err != nil {
		t.Fatal(err)
	}
	if paused.Status != agent.StatusPaused || len(paused.Pending) != 1 {
		t.Fatalf("paused %+v", paused)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAsk})
	if err != nil {
		t.Fatal(err)
	}
	defer upgraded.Close()
	res, err := upgraded.Resume(ctx, paused.Thread, map[string]any{paused.Pending[0].Key: deep.Decision{Type: deep.Approve}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("resumed legacy approval %+v", res)
	}
	if b, err := os.ReadFile(filepath.Join(workdir, "legacy.txt")); err != nil || string(b) != "approved" {
		t.Fatalf("legacy approved write = %q, %v", b, err)
	}
}

func TestApprovalModeChangesAffectOnlyNewToolCalls(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		before, after         code.ApprovalMode
		answer                deep.Decision
		oldPath               string
		oldWritten, newPaused bool
	}{
		{"reject then auto", code.ModeAsk, code.ModeAuto, deep.Decision{Type: deep.Reject}, "old.txt", false, false},
		{"plan then auto", code.ModePlan, code.ModeAuto, deep.Decision{}, "old.txt", false, false},
		{"auto then ask", code.ModeAuto, code.ModeAsk, deep.Decision{}, "old.txt", true, true},
		{"edit then plan", code.ModeAsk, code.ModePlan, deep.Decision{Type: deep.Edit, Args: json.RawMessage(`{"path":"edited.txt","content":"first"}`)}, "edited.txt", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, conf := setupProject(t)
			first, err := code.New(fake.New(fake.Config{Steps: []fake.Step{
				callStep("write", "write_file", `{"path":"old.txt","content":"first"}`), textStep("first turn"),
			}}), code.Config{Workdir: dir, ConfigDir: conf, ApprovalMode: tc.before})
			if err != nil {
				t.Fatal(err)
			}
			defer first.Close()
			res, err := first.Invoke(ctx, "", deep.Prompt("first"))
			if err != nil {
				t.Fatal(err)
			}
			if tc.answer.Type != "" {
				if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
					t.Fatalf("first result = %+v, want approval", res)
				}
				res, err = first.Resume(ctx, res.Thread, map[string]any{res.Pending[0].Key: tc.answer})
				if err != nil {
					t.Fatal(err)
				}
			}
			if res.Status != agent.StatusReady {
				t.Fatalf("first result = %+v, want ready", res)
			}
			oldPath := filepath.Join(dir, tc.oldPath)
			if tc.oldWritten {
				if b, err := os.ReadFile(oldPath); err != nil || string(b) != "first" {
					t.Fatalf("first write = %q, %v", b, err)
				}
				if err := os.Remove(oldPath); err != nil {
					t.Fatal(err)
				}
			}

			next, err := code.New(fake.New(fake.Config{Steps: []fake.Step{
				callStep("write", "write_file", `{"path":"new.txt","content":"second"}`), textStep("second turn"),
			}}), code.Config{Workdir: dir, ConfigDir: conf, ApprovalMode: tc.after})
			if err != nil {
				t.Fatal(err)
			}
			defer next.Close()
			res, err = next.Invoke(ctx, res.Thread, deep.Prompt("second"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
				t.Fatalf("old write executed on replay: %v", err)
			}
			if tc.newPaused {
				reqs := deep.Requests(res)
				if res.Status != agent.StatusPaused || len(reqs) != 1 {
					t.Fatalf("second result = %+v, want only fresh approval", res)
				}
				for _, req := range reqs {
					if !strings.Contains(string(req.Args), "new.txt") {
						t.Fatalf("historical approval requested: %+v", req)
					}
				}
			} else if res.Status != agent.StatusReady {
				t.Fatalf("second result = %+v, want ready", res)
			}
			b, err := os.ReadFile(filepath.Join(dir, "new.txt"))
			if tc.after == code.ModeAuto {
				if err != nil || string(b) != "second" {
					t.Fatalf("fresh auto write = %q, %v", b, err)
				}
			} else if !os.IsNotExist(err) {
				t.Fatalf("fresh write should not have executed: %v", err)
			}
		})
	}
}

func TestReplacementAgentKeepsBackgroundProcesses(t *testing.T) {
	if !sandbox.Default().Available() {
		t.Skip("workspace sandbox unavailable")
	}
	workdir, conf := setupProject(t)
	firstModel := fake.New(fake.Config{Steps: []fake.Step{
		callStep("bg", "bash", `{"command":"echo ready; sleep 30","run_in_background":true}`),
		textStep("started"),
	}})
	first, err := code.New(firstModel, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	res, err := first.Invoke(ctx, "", deep.Prompt("start a background process"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || res.Text() != "started" {
		t.Fatalf("start result %+v", res)
	}
	processDir := filepath.Join(first.Env.SessionDir, "processes")
	matches, err := filepath.Glob(filepath.Join(processDir, "proc_*.json"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("process leases %v, %v", matches, err)
	}
	readStatus := func() string {
		data, err := os.ReadFile(matches[0])
		if err != nil {
			t.Fatal(err)
		}
		var meta struct {
			Status string `json:"status"`
		}
		if err := json.Unmarshal(data, &meta); err != nil {
			t.Fatal(err)
		}
		return meta.Status
	}
	if status := readStatus(); status != "running" {
		t.Fatalf("initial lease status %q", status)
	}

	// /model and /approve-mode build the replacement before closing the old
	// agent. The replacement must therefore own the same process manager before
	// the old agent releases it; otherwise close-time cleanup kills the user's
	// still-running build even though the interactive session remains open.
	second, err := code.New(fake.New(fake.Config{}), code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if status := readStatus(); status != "running" {
		t.Fatalf("replacement build lease status after first close %q", status)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && readStatus() != "killed" {
		time.Sleep(20 * time.Millisecond)
	}
	if status := readStatus(); status != "killed" {
		t.Fatalf("lease status after final close %q", status)
	}
}

func TestBackgroundProcessToolsEndToEnd(t *testing.T) {
	if !sandbox.Default().Available() {
		t.Skip("workspace sandbox unavailable")
	}
	workdir, conf := setupProject(t)
	procIDRe := regexp.MustCompile(`proc_[0-9a-f]+`)
	procID := ""
	calls := 0
	message := func(stop string, blocks ...schema.Block) *schema.Message {
		return &schema.Message{Role: schema.RoleAssistant, StopReason: stop, Content: blocks}
	}
	toolUse := func(id, name, input string) *schema.Message {
		return message(schema.StopToolUse, schema.Block{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)})
	}
	resultText := func(req *model.Request, callID string) string {
		for _, msg := range req.Messages {
			for _, block := range msg.Content {
				if block.Type == schema.BlockToolResult && block.ToolCallID == callID {
					return schema.Text(block.Content) + block.Text
				}
			}
		}
		return ""
	}
	m := model.FromFunc(model.Info{Provider: "test", Model: "processes"}, model.Capabilities{Tools: true},
		func(_ context.Context, req *model.Request) (*schema.Message, error) {
			calls++
			switch calls {
			case 1:
				return toolUse("bg", "bash", `{"command":"echo ready > bgproof; echo ready; sleep 30","run_in_background":true}`), nil
			case 2:
				started := resultText(req, "bg")
				procID = procIDRe.FindString(started)
				if procID == "" {
					return message(schema.StopEndTurn, schema.Block{Type: schema.BlockText, Text: "missing process id: " + started}), nil
				}
				return toolUse("out", "bash_output", `{"process_id":"`+procID+`"}`), nil
			case 3:
				out := resultText(req, "out")
				if !strings.Contains(out, "status=running") || !strings.Contains(out, "ready") {
					return message(schema.StopEndTurn, schema.Block{Type: schema.BlockText, Text: "bad bash_output: " + out}), nil
				}
				return toolUse("kill", "kill_process", `{"process_id":"`+procID+`"}`), nil
			case 4:
				killed := resultText(req, "kill")
				if !strings.Contains(killed, "killed") {
					return message(schema.StopEndTurn, schema.Block{Type: schema.BlockText, Text: "bad kill result: " + killed}), nil
				}
				return message(schema.StopEndTurn, schema.Block{Type: schema.BlockText, Text: "done"}), nil
			default:
				return message(schema.StopEndTurn, schema.Block{Type: schema.BlockText, Text: "unexpected extra turn"}), nil
			}
		})
	a, err := code.New(m, code.Config{Workdir: workdir, ConfigDir: conf, ApprovalMode: code.ModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	res, err := a.Invoke(ctx, "", deep.Prompt("run background"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || res.Text() != "done" {
		t.Fatalf("result %+v", res)
	}
	if calls != 4 {
		t.Fatalf("model calls = %d", calls)
	}
	if _, err := os.Stat(filepath.Join(workdir, "bgproof")); err != nil {
		t.Fatalf("background output file missing: %v", err)
	}
}
