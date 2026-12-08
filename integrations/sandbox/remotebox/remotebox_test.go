package remotebox_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/integrations/sandbox/remotebox"
	"github.com/threads3/threads3/integrations/sandbox/remotebox/remoteboxtest"
	"github.com/threads3/threads3/tool"
)

// localDriver runs each "sandbox" in its own temp dir on this machine
// (paths are rewritten under it) — a stand-in to test the shared layer.
type localDriver struct {
	t       *testing.T
	n       atomic.Int32
	mu      sync.Mutex
	created []map[string]string
	gone    map[string]bool
}

func (d *localDriver) Name() string { return "Local" }

func (d *localDriver) Create(_ context.Context, o remotebox.CreateOptions) (remotebox.Instance, error) {
	d.mu.Lock()
	d.created = append(d.created, maps.Clone(o.Labels))
	d.mu.Unlock()
	return &localBox{d: d, id: fmt.Sprint("sb", d.n.Add(1)), root: d.t.TempDir()}, nil
}

type localBox struct {
	d    *localDriver
	id   string
	root string
}

func (b *localBox) ID() string { return b.id }
func (b *localBox) dead() error {
	b.d.mu.Lock()
	defer b.d.mu.Unlock()
	if b.d.gone[b.id] {
		return fmt.Errorf("%w: %s", remotebox.ErrGone, b.id)
	}
	return nil
}
func (b *localBox) path(p string) string { return filepath.Join(b.root, p) }

func (b *localBox) Exec(ctx context.Context, cmd, cwd string, out func([]byte)) (remotebox.ExecResult, error) {
	if err := b.dead(); err != nil {
		return remotebox.ExecResult{}, err
	}
	// the sandbox's "/" is root: rewrite absolute paths of the test
	cmd = strings.ReplaceAll(cmd, "'/home/", "'"+b.root+"/home/")
	c := exec.CommandContext(ctx, "bash", "-c", cmd)
	c.Dir = b.path(cwd)
	var buf bytes.Buffer
	c.Stdout, c.Stderr = &buf, &buf
	err := c.Run()
	if out != nil {
		out([]byte(strings.ReplaceAll(buf.String(), b.root, "")))
	}
	if ctx.Err() != nil {
		return remotebox.ExecResult{TimedOut: true}, nil
	}
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		return remotebox.ExecResult{}, err
	}
	return remotebox.ExecResult{ExitCode: code}, nil
}

func (b *localBox) ReadFile(_ context.Context, p string) ([]byte, error) {
	if err := b.dead(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(b.path(p))
	if os.IsNotExist(err) {
		return nil, fs.ErrNotExist
	}
	return data, err
}

func (b *localBox) WriteFile(_ context.Context, p string, data []byte) error {
	if err := b.dead(); err != nil {
		return err
	}
	os.MkdirAll(filepath.Dir(b.path(p)), 0o755)
	return os.WriteFile(b.path(p), data, 0o644)
}

func (b *localBox) Keepalive(context.Context, time.Duration) error { return b.dead() }

func (b *localBox) Kill(context.Context) error {
	b.d.mu.Lock()
	defer b.d.mu.Unlock()
	if b.d.gone == nil {
		b.d.gone = map[string]bool{}
	}
	b.d.gone[b.id] = true
	return nil
}

// gnuTools: the sandbox commands use GNU grep -P and find -printf (Linux
// images); the local stand-in needs them on this machine.
func gnuTools(t *testing.T) {
	t.Helper()
	if exec.Command("bash", "-c", "find . -maxdepth 0 -printf '' && echo x | grep -P x").Run() != nil {
		t.Skip("GNU find/grep unavailable on this machine (the Docker driver's test covers the contract)")
	}
}

func TestContractOnLocalDriver(t *testing.T) {
	gnuTools(t)
	remoteboxtest.Run(t, &localDriver{t: t}, "/home/user/workspace")
	remoteboxtest.RunExecutor(t, &localDriver{t: t}, "/home/user/workspace")
}

func TestExecutorRecreatesGoneSandboxAndReaps(t *testing.T) {
	d := &localDriver{t: t}
	x := remotebox.NewExecutor(remotebox.Config{Driver: d, Max: 1, Idle: time.Minute})
	defer x.Close()
	ctx := context.Background()
	call := func(task, in string) string {
		res, err := x.Execute(ctx, "s", "box:net", tool.Spec{Name: "write_file"}, tool.Call{TaskID: task, Input: json.RawMessage(in)})
		if err != nil {
			t.Fatal(err)
		}
		return res.Content[0].Text
	}
	call("t1", `{"path":"a","content":"x"}`)
	d.mu.Lock()
	d.gone = map[string]bool{"sb1": true}
	d.mu.Unlock()
	if got := call("t1", `{"path":"a","content":"y"}`); !strings.Contains(got, "expired and was recreated") {
		t.Fatalf("recreate: %q", got)
	}
	if got := call("t2", `{"path":"a","content":"x"}`); !strings.Contains(got, "all 1 Local sandboxes are in use") {
		t.Fatalf("max: %q", got)
	}
	if d.created[0]["threads3_task"] != "t1" {
		t.Fatalf("labels: %v", d.created)
	}
	x.ReapIdle(time.Now().Add(2 * time.Minute))
	if x.Live() != 0 {
		t.Fatalf("reap: live %d", x.Live())
	}
}

// failWriteDriver injects a provider write failure at one absolute sandbox
// path. The executor shared layer must still roll back earlier patch writes.
type failWriteDriver struct {
	base     *localDriver
	failPath string
	err      error
}

func (d *failWriteDriver) Name() string { return "FailWrite" }

func (d *failWriteDriver) Create(ctx context.Context, o remotebox.CreateOptions) (remotebox.Instance, error) {
	sb, err := d.base.Create(ctx, o)
	if err != nil {
		return nil, err
	}
	return &failWriteInstance{Instance: sb, failPath: d.failPath, err: d.err}, nil
}

type failWriteInstance struct {
	remotebox.Instance
	failPath string
	err      error
}

func (b *failWriteInstance) WriteFile(ctx context.Context, p string, data []byte) error {
	if p == b.failPath {
		return b.err
	}
	return b.Instance.WriteFile(ctx, p, data)
}

func TestExecutorApplyPatchRollsBackWriteFailure(t *testing.T) {
	injected := errors.New("injected remote write failure")
	workdir := "/home/user/workspace"
	driver := &failWriteDriver{base: &localDriver{t: t}, failPath: workdir + "/fail.txt", err: injected}
	x := remotebox.NewExecutor(remotebox.Config{Driver: driver, Workdir: workdir})
	defer x.Close()
	call := func(name, in string) (tool.Result, string) {
		t.Helper()
		res, err := x.Execute(context.Background(), "s", "box", tool.Spec{Name: name}, tool.Call{TaskID: "task", CallID: "c", Input: json.RawMessage(in)})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		text := ""
		if len(res.Content) > 0 {
			text = res.Content[0].Text
		}
		return res, text
	}
	if res, text := call("write_file", `{"path":"a.txt","content":"original\n"}`); res.IsError {
		t.Fatalf("write_file: %s", text)
	}
	patch, _ := json.Marshal(map[string]string{"patch": "*** Begin Patch\n*** Update File: a.txt\n-original\n+changed\n*** Add File: fail.txt\n+fail\n*** End Patch"})
	res, text := call("apply_patch", string(patch))
	if !res.IsError || !strings.Contains(text, injected.Error()) || !strings.Contains(text, "rolled back the whole patch") {
		t.Fatalf("apply_patch failure result: error=%v text=%q", res.IsError, text)
	}
	if _, text := call("read_file", `{"path":"a.txt"}`); !strings.Contains(text, "original") {
		t.Fatalf("a.txt after rollback: %q", text)
	}
	if res, text := call("read_file", `{"path":"fail.txt"}`); !res.IsError || !strings.Contains(text, "no such file") {
		t.Fatalf("fail.txt after rollback: error=%v text=%q", res.IsError, text)
	}
}

func TestDeepProvider(t *testing.T) {
	gnuTools(t)
	remoteboxtest.RunDeep(t, &localDriver{t: t})
}
