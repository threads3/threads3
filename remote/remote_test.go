package remote_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/remote"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/server"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

const userToken = "user-token"

type fixture struct {
	t   *testing.T
	hub *remote.Hub
	ts  *httptest.Server
	e   *runtime.Engine
	sws string // server workspace
}

func newFixture(t *testing.T, steps []fake.Step) *fixture {
	t.Helper()
	reg, err := remote.OpenRegistry(filepath.Join(t.TempDir(), "devices.json"))
	if err != nil {
		t.Fatal(err)
	}
	hub := remote.NewHub(reg)
	hub.PollWait = 300 * time.Millisecond
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	toolReg := tool.NewRegistry()
	for _, tl := range deep.CodingTools() {
		toolReg.Register(tl)
	}
	sws := t.TempDir()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: steps})},
		Tools:  toolReg, Workdir: sws, Remote: hub,
		Retry: model.RetryConfig{MaxAttempts: 1, Sleep: func(context.Context, time.Duration) error { return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ts := httptest.NewServer(server.New(server.Config{
		Engine: e, Token: userToken, Devices: hub,
		Agents: map[string]agent.Definition{"coding": {
			Name: "coding", Model: "fake", Tools: []string{"write_file", "bash", "read_file"},
			Policy: policy.Config{Mode: policy.ModeFullAuto}}},
	}))
	t.Cleanup(ts.Close)
	return &fixture{t: t, hub: hub, ts: ts, e: e, sws: sws}
}

func (f *fixture) req(method, path, token string, body any) (int, map[string]any) {
	f.t.Helper()
	var rd *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	r, _ := http.NewRequest(method, f.ts.URL+path, rd)
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (f *fixture) createDevice(name string) (string, string) {
	f.t.Helper()
	code, out := f.req("POST", "/v1/devices", userToken, map[string]string{"name": name})
	if code != 201 {
		f.t.Fatalf("create device: %d %v", code, out)
	}
	return out["device_id"].(string), out["device_token"].(string)
}

func (f *fixture) startDevice(token, ws string, tools []tool.Tool) (*remote.Device, context.CancelFunc, chan error) {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	d := &remote.Device{Server: f.ts.URL, Token: token, Workspace: ws, Tools: tools,
		StateDir: filepath.Join(ws, ".dev-state")}
	d.Logf = f.t.Logf
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	f.t.Cleanup(func() { cancel(); <-done })
	f.waitOnline(token)
	return d, cancel, done
}

func (f *fixture) waitOnline(token string) {
	f.t.Helper()
	dev, ok := f.hub.Registry.Authenticate(token)
	if !ok {
		f.t.Fatal("unknown device token")
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if on, _, gen := f.hub.Online(dev.ID); on && gen > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	f.t.Fatal("device never came online")
}

func toolMsg(id, name, input string) *schema.Message {
	return &schema.Message{ID: id, Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}
}

func textMsg(s string) *schema.Message {
	return &schema.Message{ID: "m-" + s, Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}
}

func waitRun(t *testing.T, e *runtime.Engine, runID string) runtime.RunView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	v, err := e.WaitTerminal(ctx, runID)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	return v
}

func callText(c store.CallRecord) string {
	var b strings.Builder
	if c.Result != nil {
		for _, blk := range c.Result.Content {
			b.WriteString(blk.Text)
		}
	}
	return b.String()
}

// TestRemoteEndToEnd: a run bound to a device environment writes and
// executes in the device's workspace, never the server's.
func TestRemoteEndToEnd(t *testing.T) {
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "write_file", `{"path":"hello.txt","content":"hi from device"}`)},
		{Message: toolMsg("c2", "bash", `{"command":"cat hello.txt; pwd"}`)},
		{Message: textMsg("done")},
	})
	devID, tok := f.createDevice("laptop")
	dws := t.TempDir()
	f.startDevice(tok, dws, deep.CodingTools())

	code, out := f.req("POST", "/v1/runs", userToken, map[string]any{
		"agent": "coding", "input": "go", "environment": devID})
	if code != 201 {
		t.Fatalf("submit: %d %v", code, out)
	}
	v := waitRun(t, f.e, out["run_id"].(string))
	if v.Record.Status != store.RunSucceeded || v.Record.Definition.Environment != devID {
		t.Fatalf("run: %s %+v env=%q", v.Record.Status, v.Record.Error, v.Record.Definition.Environment)
	}
	if b, err := os.ReadFile(filepath.Join(dws, "hello.txt")); err != nil || string(b) != "hi from device" {
		t.Fatalf("device file: %q %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(f.sws, "hello.txt")); err == nil {
		t.Fatal("file written in the server workspace")
	}
	real, _ := filepath.EvalSymlinks(dws)
	if got := callText(v.Calls[1]); !strings.Contains(got, "hi from device") ||
		(!strings.Contains(got, real) && !strings.Contains(got, dws)) {
		t.Fatalf("bash on device: %q (want cwd %s)", got, real)
	}
	// Device listing shows it online with capabilities.
	_, list := f.req("GET", "/v1/devices", userToken, nil)
	devs := list["devices"].([]any)
	d0 := devs[0].(map[string]any)
	if len(devs) != 1 || d0["online"] != true || d0["capabilities"].(map[string]any)["workspace"] != dws {
		t.Fatalf("devices: %v", list)
	}
}

func countingTool(n *atomic.Int32, block chan struct{}, cancelled *atomic.Bool) tool.Tool {
	return tool.Func(tool.Spec{Name: "bash", Version: "1", Effect: tool.EffectExec},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			n.Add(1)
			if block != nil {
				select {
				case <-block:
				case <-ctx.Done():
					cancelled.Store(true)
					return tool.Result{}, ctx.Err()
				}
			}
			return tool.TextResult("ran", false), nil
		})
}

func execOnce(t *testing.T, f *fixture, devID, opID string, timeout time.Duration) (tool.Result, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return f.hub.Execute(ctx, "local", devID, tool.Spec{Name: "bash"},
		tool.Call{CallID: opID, IdempotencyKey: opID, Input: json.RawMessage(`{}`)})
}

// TestExactlyOnceAndRedelivery: the same op id executes once even when
// redelivered (re-dispatch after a server restart, reconnect).
func TestExactlyOnceAndRedelivery(t *testing.T) {
	f := newFixture(t, nil)
	devID, tok := f.createDevice("box")
	var n atomic.Int32
	f.startDevice(tok, t.TempDir(), []tool.Tool{countingTool(&n, nil, nil)})

	for i := 0; i < 3; i++ {
		r, err := execOnce(t, f, devID, "call_same", 5*time.Second)
		if err != nil || r.IsError || r.Content[0].Text != "ran" {
			t.Fatalf("attempt %d: %+v %v", i, r, err)
		}
	}
	if n.Load() != 1 {
		t.Fatalf("executed %d times, want exactly once", n.Load())
	}
	// A forced new generation (reconnect) redelivers in-flight ops; the
	// journal still prevents a second execution.
	dev, _ := f.hub.Registry.Authenticate(tok)
	f.hub.Connect(dev, remote.Capabilities{})
	f.waitOnline(tok)
	if r, err := execOnce(t, f, devID, "call_same", 5*time.Second); err != nil || r.IsError {
		t.Fatalf("after reconnect: %+v %v", r, err)
	}
	if n.Load() != 1 {
		t.Fatalf("executed %d times after reconnect", n.Load())
	}
}

// TestCrashMidOperation: a journal entry left "running" by a crashed
// device process is reported as unknown, never re-executed.
func TestCrashMidOperation(t *testing.T) {
	f := newFixture(t, nil)
	devID, tok := f.createDevice("box")
	ws := t.TempDir()
	ops := filepath.Join(ws, ".dev-state", "ops")
	os.MkdirAll(ops, 0o700)
	os.WriteFile(filepath.Join(ops, "call_crash.json"), []byte(`{"op_id":"call_crash","state":"running"}`), 0o600)
	var n atomic.Int32
	f.startDevice(tok, ws, []tool.Tool{countingTool(&n, nil, nil)})
	r, err := execOnce(t, f, devID, "call_crash", 5*time.Second)
	if err != nil || !r.IsError || !strings.Contains(r.Content[0].Text, "effect unknown") {
		t.Fatalf("want effect unknown: %+v %v", r, err)
	}
	if n.Load() != 0 {
		t.Fatal("crashed operation was re-executed")
	}
}

// TestCancelReachesDevice: when the caller gives up (tool timeout or run
// cancel), the device cancels the running operation.
func TestCancelReachesDevice(t *testing.T) {
	f := newFixture(t, nil)
	devID, tok := f.createDevice("box")
	var n atomic.Int32
	var cancelled atomic.Bool
	block := make(chan struct{})
	defer close(block)
	f.startDevice(tok, t.TempDir(), []tool.Tool{countingTool(&n, block, &cancelled)})
	if _, err := execOnce(t, f, devID, "call_slow", 500*time.Millisecond); err == nil {
		t.Fatal("expected context deadline")
	}
	deadline := time.Now().Add(5 * time.Second)
	for !cancelled.Load() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !cancelled.Load() {
		t.Fatal("device never cancelled the operation")
	}
}

// TestOfflineAndStaleGeneration: undeliverable ops fail fast with
// device_unavailable; polls from a superseded session get 409.
func TestOfflineAndStaleGeneration(t *testing.T) {
	f := newFixture(t, nil)
	f.hub.OfflineAfter = 300 * time.Millisecond
	devID, tok := f.createDevice("ghost")
	r, err := execOnce(t, f, devID, "call_x", 10*time.Second)
	if err != nil || !r.IsError || !strings.Contains(r.Content[0].Text, "device_unavailable") {
		t.Fatalf("offline: %+v %v", r, err)
	}
	c1, g1 := f.req("POST", "/v1/device/connect", tok, map[string]any{})
	c2, _ := f.req("POST", "/v1/device/connect", tok, map[string]any{})
	if c1 != 200 || c2 != 200 {
		t.Fatalf("connect: %d %d", c1, c2)
	}
	if code, _ := f.req("POST", "/v1/device/poll", tok, map[string]any{"generation": g1["generation"]}); code != 409 {
		t.Fatalf("stale poll: %d", code)
	}
}

// TestDeviceAuth: device and user credentials are not interchangeable;
// revocation takes effect immediately; other scopes cannot use a device.
func TestDeviceAuth(t *testing.T) {
	f := newFixture(t, nil)
	devID, tok := f.createDevice("box")
	if code, _ := f.req("GET", "/v1/devices", tok, nil); code != 401 {
		t.Fatalf("device token on user API: %d", code)
	}
	if code, _ := f.req("POST", "/v1/device/poll", userToken, map[string]any{"generation": 1}); code != 401 {
		t.Fatalf("user token on device API: %d", code)
	}
	if code, out := f.req("POST", "/v1/runs", userToken, map[string]any{
		"agent": "coding", "input": "go", "environment": "dev_nope"}); code != 404 {
		t.Fatalf("unknown environment: %d %v", code, out)
	}
	_, _, done := f.startDevice(tok, t.TempDir(), deep.CodingTools())
	if code, _ := f.req("DELETE", "/v1/devices/"+devID, userToken, nil); code != 200 {
		t.Fatalf("delete: %d", code)
	}
	if code, _ := f.req("POST", "/v1/device/connect", tok, map[string]any{}); code != 401 {
		t.Fatalf("revoked token: %d", code)
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Fatalf("device run ended with %v", err)
		}
		done <- err // let the cleanup receive
	case <-time.After(5 * time.Second):
		t.Fatal("revoked device kept running")
	}
	// Scope isolation.
	if _, ok := f.hub.Registry.Get("other", devID); ok {
		t.Fatal("device visible in another scope")
	}
}
