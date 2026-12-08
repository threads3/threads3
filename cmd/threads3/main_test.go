package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/integrations/model/provider"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	codepkg "github.com/threads3/threads3/x/code"
	"github.com/threads3/threads3/x/serve"
)

func testDevHTTP(t *testing.T) (*httptest.Server, log.Store, string) {
	t.Helper()
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Name: "tester", Model: fake.Script(fake.Reply("hello")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(context.Background(), "cli-thread", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	reg := serve.NewRegistry()
	reg.Register("tester", func(context.Context) (serve.Agent, error) { return a, nil })
	s, err := serve.New(serve.Config{Agents: reg, Store: store, Workers: 1, Surfaces: []serve.Surface{serve.SurfaceDev}, DevWrite: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return ts, store, "cli-thread"
}

func runCLI(args ...string) (string, string, int) {
	var out, errb bytes.Buffer
	code := run(context.Background(), args, &out, &errb)
	return out.String(), errb.String(), code
}

func TestAuditCommands(t *testing.T) {
	dir := t.TempDir()
	store := log.NewJSONL(dir)
	a, err := agent.New(agent.Config{Name: "audit-cli", Model: fake.Script(fake.Reply("ok")), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(context.Background(), "audit-thread", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	seed := append([]byte(nil), priv.Seed()...)
	key := base64.StdEncoding.EncodeToString(seed)
	out, errb, code := runCLI("audit", "checkpoint", "--store", dir, "--key", key, "--key-id", "test", "audit-thread")
	if code != 0 || !strings.Contains(out, "checkpoint") {
		t.Fatalf("checkpoint code=%d out=%q err=%q", code, out, errb)
	}
	out, errb, code = runCLI("audit", "verify", "--store", dir, "--pubkey", base64.StdEncoding.EncodeToString(pub), "audit-thread")
	if code != 0 || !strings.Contains(out, "1 checkpoints verified") {
		t.Fatalf("verify code=%d out=%q err=%q", code, out, errb)
	}
	src, err := store.Open(context.Background(), "audit-thread", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	fork, err := log.Fork(context.Background(), store, src, "", log.Header{ID: "audit-fork"})
	if err != nil {
		t.Fatal(err)
	}
	_ = fork.Close()
	_ = src.Close()
	_, errb, code = runCLI("audit", "verify", "--store", dir, "--pubkey", base64.StdEncoding.EncodeToString(pub), "audit-fork")
	if code == 0 || !strings.Contains(errb, "no audit checkpoints") {
		t.Fatalf("inherited-only fork verify code=%d err=%q", code, errb)
	}
	_, errb, code = runCLI("audit", "checkpoint", "--store", dir, "--key", key, "--key-id", "test", "audit-fork")
	if code != 0 {
		t.Fatalf("fork checkpoint code=%d err=%q", code, errb)
	}
	out, errb, code = runCLI("audit", "verify", "--store", dir, "--pubkey", base64.StdEncoding.EncodeToString(pub), "audit-fork")
	if code != 0 || !strings.Contains(out, "1 checkpoints verified") {
		t.Fatalf("fork verify code=%d out=%q err=%q", code, out, errb)
	}
	export := filepath.Join(dir, "audit.jsonl")
	_, errb, code = runCLI("audit", "export", "--store", dir, "audit-thread", export)
	if code != 0 {
		t.Fatalf("export code=%d err=%q", code, errb)
	}
	raw, err := os.ReadFile(export)
	if err != nil || !bytes.Contains(raw, []byte(`"prev_hash"`)) {
		t.Fatalf("export missing hashes: %v %q", err, raw)
	}
	if err := os.Chmod(export, 0o644); err != nil {
		t.Fatal(err)
	}
	_, errb, code = runCLI("audit", "export", "--store", dir, "audit-thread", export)
	if code != 0 {
		t.Fatalf("export overwrite code=%d err=%q", code, errb)
	}
	info, err := os.Stat(export)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("export mode %o", info.Mode().Perm())
	}
}

func TestLogsAndTreeCommands(t *testing.T) {
	ts, _, thread := testDevHTTP(t)
	out, errb, code := runCLI("logs", "--server", ts.URL, thread)
	if code != 0 || !strings.Contains(out, `"type":"message"`) {
		t.Fatalf("logs code=%d out=%q err=%q", code, out, errb)
	}
	out, errb, code = runCLI("tree", "--server", ts.URL, thread)
	if code != 0 || !strings.Contains(out, "user") || !strings.Contains(out, "*") {
		t.Fatalf("tree code=%d out=%q err=%q", code, out, errb)
	}
}

func TestForkCommand(t *testing.T) {
	ts, store, thread := testDevHTTP(t)
	h, err := store.Open(context.Background(), thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	var step string
	for _, e := range entries {
		if e.Type == log.Step.Name() {
			step = e.ID
		}
	}
	if step == "" {
		t.Fatal("no step entry")
	}
	out, errb, code := runCLI("fork", "--server", ts.URL, thread, step, "cli-fork")
	if code != 0 || strings.TrimSpace(out) != "cli-fork" {
		t.Fatalf("fork code=%d out=%q err=%q", code, out, errb)
	}
	if _, err := store.Stat(context.Background(), "cli-fork"); err != nil {
		t.Fatal(err)
	}
}

func TestDevAddrValidation(t *testing.T) {
	_, _, code := runCLI("dev", "--addr", "0.0.0.0:9999", "--store", t.TempDir())
	if code == 0 {
		t.Fatal("non-loopback addr accepted")
	}
}

func TestDevServerStartsOnLoopback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	outR, outW := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		var errb bytes.Buffer
		code := run(ctx, []string{"dev", "--addr", "127.0.0.1:0", "--store", t.TempDir()}, outW, &errb)
		if code != 0 {
			errCh <- errString(errb.String())
			return
		}
		errCh <- nil
	}()
	line := make([]byte, 0, 128)
	buf := make([]byte, 1)
	deadline := time.Now().Add(3 * time.Second)
	for !bytes.Contains(line, []byte("\n")) && time.Now().Before(deadline) {
		n, err := outR.Read(buf)
		if n > 0 {
			line = append(line, buf[0])
		}
		if err != nil {
			break
		}
	}
	if !strings.Contains(string(line), "127.0.0.1:") {
		t.Fatalf("startup line %q", line)
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("dev server did not stop")
	}
	_ = outW.Close()
}

type errString string

func (e errString) Error() string { return string(e) }

func TestEvalsCaptureCommand(t *testing.T) {
	ts, _, thread := testDevHTTP(t)
	outPath := filepath.Join(t.TempDir(), "cases.jsonl")
	out, errb, code := runCLI("evals", "capture", "--server", ts.URL, thread, outPath)
	if code != 0 || !strings.Contains(out, "captured") {
		t.Fatalf("capture code=%d out=%q err=%q", code, out, errb)
	}
	data, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"input":"hi"`) || !strings.Contains(string(data), `"text":"hello"`) {
		t.Fatalf("case %s", data)
	}
}

func TestEvalsCICommand(t *testing.T) {
	dir := t.TempDir()
	ds := filepath.Join(dir, "cases.jsonl")
	if err := os.WriteFile(ds, []byte(`{"id":"c1","input":"q","expected":{"text":"answer"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(dir, "evals.yaml")
	yaml := "suites:\n  - dataset: " + ds + "\n    target: printf answer\n    evaluators: [exact_match]\n    gate: {min_score: 1}\n"
	if err := os.WriteFile(cfg, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	junit := filepath.Join(dir, "junit.xml")
	md := filepath.Join(dir, "summary.md")
	out, errb, code := runCLI("evals", "ci", "--config", cfg, "--junit", junit, "--markdown", md)
	if code != 0 || !strings.Contains(out, "mean 1.000") {
		t.Fatalf("ci code=%d out=%q err=%q", code, out, errb)
	}
	for _, path := range []string{junit, md} {
		if st, err := os.Stat(path); err != nil || st.Size() == 0 {
			t.Fatalf("%s missing: %v", path, err)
		}
	}
}

func TestEvalsCIGateFailure(t *testing.T) {
	dir := t.TempDir()
	ds := filepath.Join(dir, "cases.jsonl")
	if err := os.WriteFile(ds, []byte(`{"id":"c1","input":"q","expected":{"text":"answer"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(dir, "evals.yaml")
	yaml := "suites:\n  - dataset: " + ds + "\n    target: printf wrong\n    evaluators: [exact_match]\n    gate: {min_score: 1}\n"
	if err := os.WriteFile(cfg, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, code := runCLI("evals", "ci", "--config", cfg)
	if code == 0 {
		t.Fatal("gate failure accepted")
	}
}

func TestClientRejectsPlainHTTPRemoteToken(t *testing.T) {
	if _, err := newClient("http://example.com", "secret"); err == nil {
		t.Fatal("remote plain HTTP token accepted")
	}
	if _, err := newClient("https://example.com", "secret"); err != nil {
		t.Fatal(err)
	}
	if _, err := newClient("http://127.0.0.1:7733", "secret"); err != nil {
		t.Fatal(err)
	}
}

func TestWatchHelpers(t *testing.T) {
	args := withoutWatchArgs([]string{"--watch", "--store", "x", "--watch=true"})
	if len(args) != 2 || args[0] != "--store" || args[1] != "x" {
		t.Fatalf("args %#v", args)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "cmd", "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got := moduleRoot(filepath.Join(dir, "cmd", "x")); got != dir {
		t.Fatalf("root %q", got)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.go"), []byte("package x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := watchFingerprint(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.go"), []byte("package x // change\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	b, err := watchFingerprint(dir)
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("fingerprint did not change")
	}
}

func TestLoopbackRequestHost(t *testing.T) {
	for _, host := range []string{"127.0.0.1:7733", "localhost:7733", "localhost.", "[::1]:7733"} {
		if !loopbackRequestHost(host) {
			t.Fatalf("%s rejected", host)
		}
	}
	for _, host := range []string{"evil.example:7733", "2130706433:7733", "", "127.0.0.1.evil.example"} {
		if loopbackRequestHost(host) {
			t.Fatalf("%s accepted", host)
		}
	}
}

func TestClientDoesNotFollowRedirects(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/dev/threads/x/tree" {
			http.Redirect(w, r, "http://127.0.0.1:1/target", http.StatusTemporaryRedirect)
			return
		}
	}))
	defer ts.Close()
	client, err := newClient(ts.URL, "secret")
	if err != nil {
		t.Fatal(err)
	}
	_, err = getTree(context.Background(), client, "x")
	if err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("redirect followed or unexpected error: %v", err)
	}
}

var cliModelMu sync.Mutex
var cliModelSteps []fake.Step

func init() {
	provider.Register("testcli", func(func(string) string, string) (model.Model, error) {
		cliModelMu.Lock()
		defer cliModelMu.Unlock()
		return fake.New(fake.Config{Steps: append([]fake.Step(nil), cliModelSteps...)}), nil
	})
}

func setCLIModel(steps ...fake.Step) {
	cliModelMu.Lock()
	defer cliModelMu.Unlock()
	cliModelSteps = append([]fake.Step(nil), steps...)
}

func setupHeadless(t *testing.T) string {
	t.Helper()
	workdir := t.TempDir()
	conf := t.TempDir()
	t.Setenv("THREADS3_CONFIG_DIR", conf)
	if err := os.Mkdir(filepath.Join(workdir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	return workdir
}

func TestCodeHeadlessJSON(t *testing.T) {
	workdir := setupHeadless(t)
	setCLIModel(fake.Reply("headless answer"))
	out, errb, code := runCLI("code", "--workdir", workdir, "--model", "testcli:x", "-p", "hello", "--output", "json")
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q", code, out, errb)
	}
	var res struct {
		Thread string `json:"thread"`
		Status string `json:"status"`
		Text   string `json:"text"`
	}
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("json %q: %v", out, err)
	}
	if res.Thread == "" || res.Status != "ready" || res.Text != "headless answer" {
		t.Fatalf("result %+v", res)
	}
}

func TestCodeHeadlessExpandsFileRefs(t *testing.T) {
	workdir := setupHeadless(t)
	if err := os.WriteFile(filepath.Join(workdir, "note.txt"), []byte("file fact"), 0o600); err != nil {
		t.Fatal(err)
	}
	setCLIModel(fake.Reply("read it"))
	out, errb, code := runCLI("code", "--workdir", workdir, "--model", "testcli:x", "-p", "read @note.txt")
	if code != 0 || strings.TrimSpace(out) != "read it" {
		t.Fatalf("code=%d out=%q err=%q", code, out, errb)
	}
}

func TestTrustCommandEnablesProjectProfile(t *testing.T) {
	workdir := setupHeadless(t)
	conf := os.Getenv("THREADS3_CONFIG_DIR")
	if err := os.MkdirAll(filepath.Join(workdir, ".threads3"), 0o755); err != nil {
		t.Fatal(err)
	}
	profile := "extensions:\n  - id: rules\n    use: code/prompt\n    config: {text: trusted prompt}\n"
	if err := os.WriteFile(filepath.Join(workdir, ".threads3", "profile.yaml"), []byte(profile), 0o600); err != nil {
		t.Fatal(err)
	}
	setCLIModel(fake.Reply("ok"))
	_, errb, code := runCLI("code", "--workdir", workdir, "--model", "testcli:x", "-p", "hi")
	if code == 0 || !strings.Contains(errb, "not trusted") {
		t.Fatalf("untrusted code=%d err=%q", code, errb)
	}
	out, errb, code := runCLI("trust", "--workdir", workdir)
	if code != 0 || !strings.Contains(out, "trusted ") {
		t.Fatalf("trust code=%d out=%q err=%q", code, out, errb)
	}
	if _, err := os.Stat(filepath.Join(conf, "trusted-code-profile.json")); err != nil {
		t.Fatal(err)
	}
	out, errb, code = runCLI("code", "--workdir", workdir, "--model", "testcli:x", "-p", "hi")
	if code != 0 || strings.TrimSpace(out) != "ok" {
		t.Fatalf("trusted code=%d out=%q err=%q", code, out, errb)
	}
}

func TestHeadlessRejectsInteractiveResumeAndBadOutput(t *testing.T) {
	workdir := setupHeadless(t)
	setCLIModel(fake.Reply("ok"))
	_, _, code := runCLI("code", "--workdir", workdir, "--model", "testcli:x", "-p", "hi", "--resume")
	if code == 0 {
		t.Fatal("--resume with -p accepted")
	}
	_, _, code = runCLI("code", "--workdir", workdir, "--model", "testcli:x", "-p", "hi", "--output", "yaml")
	if code == 0 {
		t.Fatal("bad output accepted")
	}
}

func TestExtensionCommandsComeFromProfile(t *testing.T) {
	workdir := setupHeadless(t)
	conf := os.Getenv("THREADS3_CONFIG_DIR")
	if err := os.WriteFile(filepath.Join(conf, "profile.yaml"), []byte("extensions:\n  - id: hello\n    use: code/command\n    config: {text: hello command}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env, err := codepkg.Prepare(codepkg.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	prof, err := codepkg.LoadProfile(env)
	if err != nil {
		t.Fatal(err)
	}
	defer prof.Close()
	cmds := extensionCommands(prof)
	if got := cmds["hello"]("ignored"); got != "hello command" {
		t.Fatalf("command %q", got)
	}
}

func TestExtensionCommandNamesAreNormalized(t *testing.T) {
	workdir := setupHeadless(t)
	conf := os.Getenv("THREADS3_CONFIG_DIR")
	profile := "extensions:\n  - id: mixed\n    use: code/command\n    config: {name: RunTests, text: mixed ok}\n  - id: undo\n    use: code/command\n    config: {text: bad undo}\n"
	if err := os.WriteFile(filepath.Join(conf, "profile.yaml"), []byte(profile), 0o600); err != nil {
		t.Fatal(err)
	}
	env, err := codepkg.Prepare(codepkg.Config{Workdir: workdir, ConfigDir: conf})
	if err != nil {
		t.Fatal(err)
	}
	prof, err := codepkg.LoadProfile(env)
	if err != nil {
		t.Fatal(err)
	}
	defer prof.Close()
	cmds := extensionCommands(prof)
	if got := cmds["runtests"](""); got != "mixed ok" {
		t.Fatalf("mixed %q", got)
	}
	if cmds["undo"] != nil {
		t.Fatal("built-in undo overridden")
	}
}
