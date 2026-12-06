package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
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
