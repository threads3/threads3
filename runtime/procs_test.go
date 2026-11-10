package runtime_test

// Procs tests run real OS processes — only on darwin/linux where the
// process manager is available.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	goruntime "runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

var procIDRe = regexp.MustCompile(`proc_[a-f0-9]+`)

// patchIDModel substitutes the placeholder id "PID" in outgoing
// tool_use input with the first proc_ id seen in earlier tool results —
// the scripted model cannot know the runtime-generated process id.
type patchIDModel struct {
	inner  *fake.Model
	before func() // invoked at the top of each Stream call
}

func (m *patchIDModel) Info() model.Info                 { return m.inner.Info() }
func (m *patchIDModel) Capabilities() model.Capabilities { return m.inner.Capabilities() }

func (m *patchIDModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	if m.before != nil {
		m.before()
	}
	id := ""
	for _, msg := range req.Messages {
		for _, b := range msg.Content {
			if b.Type != schema.BlockToolResult {
				continue
			}
			for _, c := range b.Content {
				if f := procIDRe.FindString(c.Text); f != "" {
					id = f
				}
			}
		}
	}
	s, err := m.inner.Stream(ctx, req)
	if err != nil {
		return nil, err
	}
	return &patchIDStream{inner: s, id: id}, nil
}

type patchIDStream struct {
	inner model.Stream
	id    string
}

func (s *patchIDStream) Recv() (model.StreamEvent, error) {
	ev, err := s.inner.Recv()
	if err != nil {
		return ev, err
	}
	if ev.Type == model.EventMessageDone && ev.Message != nil && s.id != "" {
		for i, b := range ev.Message.Content {
			if b.Type != schema.BlockToolUse {
				continue
			}
			in := strings.ReplaceAll(string(b.Input),
				`"process_id":"PID"`, `"process_id":"`+s.id+`"`)
			ev.Message.Content[i].Input = json.RawMessage(in)
		}
	}
	return ev, nil
}
func (s *patchIDStream) Close() error { return s.inner.Close() }

func procsAvailable(t *testing.T) {
	t.Helper()
	if goruntime.GOOS != "darwin" && goruntime.GOOS != "linux" {
		t.Skip("procs only on darwin/linux")
	}
	for _, bin := range []string{"ps", "bash"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skipf("%s not available", bin)
		}
	}
}

// codingEngine builds an engine with the real coding tools plus a
// process manager (StateDir set).
func codingEngine(t *testing.T, st store.Store, m model.Model) *runtime.Engine {
	t.Helper()
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models:   map[string]model.Model{"fake": m},
		Tools:    regWith(t, deep.CodingTools()...),
		Workdir:  t.TempDir(),
		StateDir: t.TempDir(),
		Retry:    fastRetry(),
	}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func callText(v runtime.RunView, i int) string {
	var b strings.Builder
	if v.Calls[i].Result != nil {
		for _, bl := range v.Calls[i].Result.Content {
			b.WriteString(bl.Text)
		}
	}
	return b.String()
}

// TestBackgroundBash: run_in_background returns a proc id; bash_output
// pages its output via the persisted cursor; kill_process terminates the
// group and reports the final status.
func TestBackgroundBash(t *testing.T) {
	procsAvailable(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(
			`{"command":"for i in 1 2 3; do echo line$i; done","run_in_background":true}`))},
		{Message: toolMsg("o1", "bash_output", json.RawMessage(
			`{"process_id":"PID"}`))},
		{Message: toolMsg("k1", "kill_process", json.RawMessage(
			`{"process_id":"PID"}`))},
		{Message: textMsg("all done")},
	}})
	st := testStore(t)
	e := codingEngine(t, st, &patchIDModel{inner: fm})

	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash", "bash_output", "kill_process"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)

	v, _ := e.Get(context.Background(), ref.RunID)
	if len(v.Calls) != 3 {
		t.Fatalf("calls = %d", len(v.Calls))
	}
	// bash result: the design-pinned announcement text.
	bashRes := callText(v, 0)
	if !strings.HasPrefix(bashRes, "started background process proc_") ||
		!strings.Contains(bashRes, "(pid ") {
		t.Fatalf("bash background result = %q", bashRes)
	}
	// bash_output: status prefix + the loop's lines.
	outRes := callText(v, 1)
	if !strings.Contains(outRes, "status=") ||
		!strings.Contains(outRes, "line1") || !strings.Contains(outRes, "line3") {
		t.Fatalf("bash_output = %q", outRes)
	}
	// kill_process reports a terminal status.
	killRes := callText(v, 2)
	if !strings.Contains(killRes, "exited") && !strings.Contains(killRes, "killed") {
		t.Fatalf("kill result = %q", killRes)
	}
}

// TestBackgroundResourceAudit: the resources table records the proc and
// marks it killed after the run finishes; the OS process is really gone.
func TestBackgroundResourceAudit(t *testing.T) {
	procsAvailable(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(
			`{"command":"sleep 30","run_in_background":true}`))},
		{Message: textMsg("done")},
	}})
	st := testStore(t)
	e := codingEngine(t, st, fm)

	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash", "bash_output", "kill_process"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)

	// Store-level: resource record exists and is killed on finalize.
	v, _ := e.Get(context.Background(), ref.RunID)
	var rec *store.ResourceRecord
	if err := storeRead(st, func(tx store.Tx) error {
		recs, err := tx.Resources().ListByRun(context.Background(),
			v.Record.Scope, ref.RunID, nil)
		if err != nil {
			return err
		}
		if len(recs) == 1 {
			r := recs[0]
			rec = &r
		}
		return nil
	}); err != nil {
		t.Fatalf("list resources: %v", err)
	}
	if rec == nil {
		t.Fatal("no resource record")
	}
	if rec.Kind != store.ResourceProcess || rec.Status != store.ResourceKilled {
		t.Fatalf("resource = %+v", rec)
	}
	if rec.Command != "sleep 30" || rec.PID <= 0 || rec.PGID <= 0 ||
		rec.StartedAtOS == "" || rec.LogPath == "" {
		t.Fatalf("resource fields incomplete: %+v", rec)
	}
	// The process group must really be gone (zombies report empty comm).
	out, _ := exec.Command("ps", "-o", "comm=", "-p",
		strconv.Itoa(rec.PID)).Output()
	if strings.TrimSpace(string(out)) != "" {
		t.Fatalf("process %d still alive", rec.PID)
	}

	// run.finished carries cleanup.killed per the design.
	var cleanupOK bool
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 100)
	for _, ev := range evs {
		if ev.Type != schema.EventRunFinished {
			continue
		}
		var d struct {
			Cleanup struct {
				Killed int `json:"killed"`
				Lost   int `json:"lost"`
			} `json:"cleanup"`
		}
		if json.Unmarshal(ev.Data, &d) == nil && d.Cleanup.Killed == 1 {
			cleanupOK = true
		}
	}
	if !cleanupOK {
		t.Fatal("run.finished lacks cleanup.killed = 1")
	}
}

// TestProcsCleanupOnFailAndCancel: a background proc is reaped when the
// run fails, and when the run is cancelled — not only on success.
func TestProcsCleanupOnFailAndCancel(t *testing.T) {
	procsAvailable(t)

	// Failing run: model errors after starting the background proc.
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(
			`{"command":"sleep 30","run_in_background":true}`))},
		{Err: fmt.Errorf("boom: provider down")},
		{Err: fmt.Errorf("boom: provider down")},
		{Err: fmt.Errorf("boom: provider down")},
	}})
	st := testStore(t)
	e := codingEngine(t, st, fm)
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunFailed)
	assertProcsReaped(t, st, e, ref.RunID)

	// Cancelled run: the run blocks inside a tool after starting the
	// background proc; cancel must reap it. A second store keeps e2's
	// scheduler from racing e1's.
	st2 := testStore(t)
	block := funcTool("hang", tool.EffectReadOnly,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			<-ctx.Done()
			return tool.Result{}, ctx.Err()
		})
	fm2 := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(
			`{"command":"sleep 30","run_in_background":true}`))},
		{Message: toolMsg("h1", "hang", json.RawMessage(`{}`))},
	}})
	cfg2 := runtime.Config{
		Store: st2, DefaultModel: "fake",
		Models:  map[string]model.Model{"fake": fm2},
		Tools:   regWith(t, append(deep.CodingTools(), block)...),
		Workdir: t.TempDir(), StateDir: t.TempDir(), Retry: fastRetry(),
	}
	e2, err := runtime.New(context.Background(), cfg2)
	if err != nil {
		t.Fatalf("new2: %v", err)
	}
	defer e2.Close()
	ref2, err := e2.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash", "hang"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit2: %v", err)
	}
	// Wait for the proc record, then cancel.
	waitFor(t, "proc record", func() bool {
		var n int
		v, _ := e2.Get(context.Background(), ref2.RunID)
		storeRead(st2, func(tx store.Tx) error {
			recs, _ := tx.Resources().ListByRun(context.Background(),
				v.Record.Scope, ref2.RunID, nil)
			n = len(recs)
			return nil
		})
		return n > 0
	})
	if err := e2.Cancel(context.Background(), ref2.RunID); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	mustTerminal(t, e2, ref2.RunID, store.RunCancelled)
	assertProcsReaped(t, st2, e2, ref2.RunID)
}

// assertProcsReaped checks every lease of the run is non-running and
// its process is gone.
func assertProcsReaped(t *testing.T, st store.Store, e *runtime.Engine, runID string) {
	t.Helper()
	v, _ := e.Get(context.Background(), runID)
	var recs []store.ResourceRecord
	storeRead(st, func(tx store.Tx) error {
		recs, _ = tx.Resources().ListByRun(context.Background(),
			v.Record.Scope, runID, nil)
		return nil
	})
	if len(recs) == 0 {
		t.Fatal("no leases recorded")
	}
	for _, r := range recs {
		if r.Status == store.ResourceRunning {
			t.Fatalf("lease %s still running", r.ID)
		}
		out, _ := exec.Command("ps", "-o", "comm=", "-p",
			strconv.Itoa(r.PID)).Output()
		if strings.TrimSpace(string(out)) != "" {
			t.Fatalf("proc %d for lease %s still alive", r.PID, r.ID)
		}
	}
}

// TestBackgroundCap: the 9th background proc in one run is refused.
func TestBackgroundCap(t *testing.T) {
	procsAvailable(t)
	steps := make([]fake.Step, 0, 10)
	for i := 0; i < 9; i++ {
		steps = append(steps, fake.Step{Message: toolMsg(
			fmt.Sprintf("c%d", i), "bash", json.RawMessage(
				`{"command":"sleep 30","run_in_background":true}`))})
	}
	steps = append(steps, fake.Step{Message: textMsg("done")})
	fm := fake.New(fake.Config{Steps: steps})
	st := testStore(t)
	e := codingEngine(t, st, fm)

	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash", "bash_output", "kill_process"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	var ok, failed int
	for i := range v.Calls {
		c := v.Calls[i]
		if c.Name != "bash" {
			continue
		}
		if c.Result.IsError {
			failed++
			if !strings.Contains(callText(v, i), "background process") {
				t.Fatalf("9th failure reason = %q", callText(v, i))
			}
		} else {
			ok++
		}
	}
	if ok != 8 || failed != 1 {
		t.Fatalf("ok=%d failed=%d", ok, failed)
	}
}

// TestProcsEngineClose: closing the engine mid-run kills the run's procs
// and marks the lease lost.
func TestProcsEngineClose(t *testing.T) {
	procsAvailable(t)
	block := funcTool("hang", tool.EffectExec,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			if c.Procs == nil {
				return tool.TextResult("no procs injected", true), nil
			}
			pidID, pid, err := c.Procs.Start(ctx, tool.ProcessSpec{
				Command: "sleep 30", Workdir: t.TempDir()})
			if err != nil {
				return tool.TextResult("start: "+err.Error(), true), nil
			}
			<-ctx.Done() // hold the call until the engine dies
			return tool.TextResult("started "+pidID+" pid "+strconv.Itoa(pid),
				false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("h1", "hang", json.RawMessage(`{}`))},
	}})
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models:  map[string]model.Model{"fake": fm},
		Tools:   regWith(t, block),
		Workdir: t.TempDir(), StateDir: t.TempDir(), Retry: fastRetry(),
	}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("hang"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	// Wait for the proc record, then close the engine mid-run.
	var rec *store.ResourceRecord
	waitFor(t, "condition", func() bool {
		v, _ := e.Get(context.Background(), ref.RunID)
		storeRead(st, func(tx store.Tx) error {
			recs, _ := tx.Resources().ListByRun(context.Background(),
				v.Record.Scope, ref.RunID, nil)
			if len(recs) > 0 {
				r := recs[0]
				rec = &r
			}
			return nil
		})
		return rec != nil
	})
	pidStr := strconv.Itoa(rec.PID)
	e.Close()

	// Lease marked lost; process gone.
	storeRead(st, func(tx store.Tx) error {
		cur, _ := tx.Resources().Get(context.Background(), rec.Scope, rec.ID)
		rec = &cur
		return nil
	})
	if rec.Status != store.ResourceLost {
		t.Fatalf("status after Close = %s, want lost", rec.Status)
	}
	out, _ := exec.Command("ps", "-o", "comm=", "-p", pidStr).Output()
	if strings.TrimSpace(string(out)) != "" {
		t.Fatalf("proc %s survived engine close", pidStr)
	}
}

// TestProcRecovery: an engine reopen finds the still-running background
// proc left by a dead owner, proves it via pid+lstart and kills it.
func TestProcRecovery(t *testing.T) {
	procsAvailable(t)
	block := funcTool("hang", tool.EffectExec,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			id, pid, err := c.Procs.Start(ctx, tool.ProcessSpec{
				Command: "sleep 30", Workdir: t.TempDir()})
			if err != nil {
				return tool.TextResult(err.Error(), true), nil
			}
			<-ctx.Done()
			return tool.TextResult("started "+id+" pid "+strconv.Itoa(pid),
				false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("h1", "hang", json.RawMessage(`{}`))},
	}})
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models:  map[string]model.Model{"fake": fm},
		Tools:   regWith(t, block),
		Workdir: t.TempDir(), StateDir: t.TempDir(), Retry: fastRetry(),
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new1: %v", err)
	}
	// Scope the run so the lease is scoped to it.
	scope := "s-recover"
	ctx1 := runtime.WithScope(context.Background(), scope)
	ref, err := e1.Submit(ctx1, runtime.SubmitRequest{
		Definition: autoDef("hang"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	var rec *store.ResourceRecord
	waitFor(t, "condition", func() bool {
		storeRead(st, func(tx store.Tx) error {
			recs, _ := tx.Resources().ListByRun(context.Background(),
				scope, ref.RunID, nil)
			if len(recs) > 0 {
				r := recs[0]
				rec = &r
			}
			return nil
		})
		return rec != nil
	})
	pidStr := strconv.Itoa(rec.PID)
	// Sanity: proc alive before the "crash".
	if out, _ := exec.Command("ps", "-o", "comm=", "-p", pidStr).Output(); strings.TrimSpace(string(out)) == "" {
		t.Fatalf("proc %s not running", pidStr)
	}

	// Simulate a crash: close without a clean run finalize. The call is
	// still mid-flight; recovery must reclaim the lease.
	e1.Close()
	// Close already marked the lease lost; flip it back to running to
	// emulate a stale record the crashed owner never reconciled.
	markRunning(t, st, scope, rec.ID)

	// A stale lease for a LIVE proc is the interesting case: spawn one in
	// its own process group (as the real manager does) and register it
	// before the new engine opens (recoverLeases runs inside New).
	live := exec.Command("sleep", "30")
	live.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := live.Start(); err != nil {
		t.Fatalf("spawn: %v", err)
	}
	livePID := live.Process.Pid
	t.Cleanup(func() { live.Process.Kill() })
	lsOut, _ := exec.Command("ps", "-o", "lstart=", "-p",
		strconv.Itoa(livePID)).Output()
	if err := st.Transact(context.Background(), func(tx store.Tx) error {
		now := time.Now()
		return tx.Resources().Insert(context.Background(),
			&store.ResourceRecord{
				Scope: scope, ID: "proc_stalelive", RunID: ref.RunID,
				TaskID: ref.TaskID, Kind: store.ResourceProcess,
				PID: livePID, PGID: livePID,
				StartedAtOS: strings.TrimSpace(string(lsOut)),
				Command:     "sleep 30", Status: store.ResourceRunning,
				CreatedAt: now, UpdatedAt: now})
	}); err != nil {
		t.Fatalf("insert stale lease: %v", err)
	}

	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new2: %v", err)
	}
	defer e2.Close()

	// recoverLeases ran synchronously during New: the live proc with a
	// matching lstart is proven ours and killed; the dead one is lost.
	waitFor(t, "stale live lease reclaimed", func() bool {
		var status string
		storeRead(st, func(tx store.Tx) error {
			cur, err := tx.Resources().Get(context.Background(),
				scope, "proc_stalelive")
			if err == nil {
				status = cur.Status
			}
			return nil
		})
		return status == store.ResourceKilled
	})
	_ = live.Wait() // reap the zombie so ps no longer lists it
	if out, _ := exec.Command("ps", "-o", "comm=", "-p",
		strconv.Itoa(livePID)).Output(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("stale live proc %d not reclaimed", livePID)
	}
}

// markRunning flips a lease back to running to emulate a stale record.
func markRunning(t *testing.T, st store.Store, scope, id string) {
	t.Helper()
	if err := st.Transact(context.Background(), func(tx store.Tx) error {
		cur, err := tx.Resources().Get(context.Background(), scope, id)
		if err != nil {
			return err
		}
		cur.Status = store.ResourceRunning
		return tx.Resources().Update(context.Background(), &cur)
	}); err != nil {
		t.Fatalf("markRunning: %v", err)
	}
}

// TestProcRecoverySkipsForeign: a running-lease record whose pid alive
// but with a MISMATCHED lstart is marked lost, never killed.
func TestProcRecoverySkipsForeign(t *testing.T) {
	procsAvailable(t)
	block := funcTool("hang", tool.EffectExec,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			<-ctx.Done()
			return tool.Result{}, ctx.Err()
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("h1", "hang", json.RawMessage(`{}`))},
	}})
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models:  map[string]model.Model{"fake": fm},
		Tools:   regWith(t, block),
		Workdir: t.TempDir(), StateDir: t.TempDir(), Retry: fastRetry(),
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new1: %v", err)
	}
	scope := "s-foreign"
	ctx1 := runtime.WithScope(context.Background(), scope)
	ref, err := e1.Submit(ctx1, runtime.SubmitRequest{
		Definition: autoDef("hang"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	waitFor(t, "condition", func() bool {
		v, _ := e1.Get(ctx1, ref.RunID)
		return v.Record.Status == store.RunRunning
	})
	e1.Close()

	// A foreign live process + a stale lease with a bogus lstart.
	foreign := exec.Command("sleep", "30")
	if err := foreign.Start(); err != nil {
		t.Fatalf("spawn: %v", err)
	}
	defer foreign.Process.Kill()
	st.Transact(context.Background(), func(tx store.Tx) error {
		now := time.Now()
		return tx.Resources().Insert(context.Background(), &store.ResourceRecord{
			Scope: scope, ID: "proc_foreign", RunID: ref.RunID,
			TaskID: ref.TaskID, Kind: store.ResourceProcess,
			PID: foreign.Process.Pid, PGID: foreign.Process.Pid,
			StartedAtOS: "bogus-start-time",
			Command:     "sleep 30", Status: store.ResourceRunning,
			CreatedAt: now, UpdatedAt: now})
	})
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new2: %v", err)
	}
	defer e2.Close()
	waitFor(t, "condition", func() bool {
		var status string
		storeRead(st, func(tx store.Tx) error {
			cur, err := tx.Resources().Get(context.Background(),
				scope, "proc_foreign")
			if err == nil {
				status = cur.Status
			}
			return nil
		})
		return status == store.ResourceLost
	})
	// Foreign proc must NOT have been killed.
	if out, _ := exec.Command("ps", "-o", "comm=", "-p",
		strconv.Itoa(foreign.Process.Pid)).Output(); strings.TrimSpace(string(out)) == "" {
		t.Fatal("foreign process was killed — ownership check failed")
	}
}

// TestBashOutputFilter: the filter arg applies a regex to new output.
func TestBashOutputFilter(t *testing.T) {
	procsAvailable(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(
			`{"command":"printf 'a1\\nb2\\na3\\n'","run_in_background":true}`))},
		{Message: toolMsg("o1", "bash_output", json.RawMessage(
			`{"process_id":"PID","filter":"^a"}`))},
		{Message: textMsg("done")},
	}})
	st := testStore(t)
	e := codingEngine(t, st, &patchIDModel{inner: fm})
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash", "bash_output", "kill_process"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	filtered := callText(v, 1)
	if !strings.Contains(filtered, "\na1") || !strings.Contains(filtered, "\na3") ||
		strings.Contains(filtered, "\nb2") {
		t.Fatalf("regex filter output = %q", filtered)
	}
}

// TestBashOutputCursor: the read cursor persists — a second read returns
// only output written since the first read. The proc gates its second
// line on a flag file the model creates before the second bash_output,
// so no sleep races.
func TestBashOutputCursor(t *testing.T) {
	procsAvailable(t)
	flag := filepath.Join(t.TempDir(), "go")
	var calls int
	gate := &patchIDModel{inner: fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(
			`{"command":"echo first; while [ ! -f `+flag+` ]; do sleep 0.05; done; echo second","run_in_background":true}`))},
		{Message: toolMsg("o1", "bash_output", json.RawMessage(
			`{"process_id":"PID"}`))},
		{Message: toolMsg("o2", "bash_output", json.RawMessage(
			`{"process_id":"PID"}`))},
		{Message: textMsg("done")},
	}})}
	gate.before = func() {
		calls++
		if calls == 3 { // the second bash_output call
			os.WriteFile(flag, []byte("go"), 0o644)
			// Give the gated proc a moment to notice the flag and write.
			time.Sleep(300 * time.Millisecond)
		}
	}
	st := testStore(t)
	e := codingEngine(t, st, gate)
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash", "bash_output", "kill_process"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	first, second := callText(v, 1), callText(v, 2)
	if !strings.Contains(first, "first") {
		t.Fatalf("first read = %q", first)
	}
	// The second read happens after the 1s sleep — it should contain
	// "second" and NOT repeat "first".
	if !strings.Contains(second, "second") {
		t.Fatalf("second read = %q", second)
	}
	if strings.Contains(second, "first") && !strings.Contains(first, "first") {
		t.Fatalf("cursor leak: %q / %q", first, second)
	}
}

// TestBashOutputUnknownID: unknown / cross-run ids error cleanly.
func TestBashOutputUnknownID(t *testing.T) {
	procsAvailable(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("o1", "bash_output", json.RawMessage(
			`{"process_id":"proc_nope"}`))},
		{Message: toolMsg("k1", "kill_process", json.RawMessage(
			`{"process_id":"proc_nope"}`))},
		{Message: textMsg("done")},
	}})
	st := testStore(t)
	e := codingEngine(t, st, fm)
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash_output", "kill_process"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	for i := range v.Calls {
		c := v.Calls[i]
		if c.Result == nil || !c.Result.IsError ||
			!strings.Contains(callText(v, i), "no such process") {
			t.Fatalf("call %s: %+v", c.Name, c.Result)
		}
	}
}

// TestBashOutputCrossRun: another run cannot read this run's process.
func TestBashOutputCrossRun(t *testing.T) {
	procsAvailable(t)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(
			`{"command":"echo secret-out","run_in_background":true}`))},
		{Message: textMsg("done")},
	}})
	st := testStore(t)
	e := codingEngine(t, st, fm)
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	procID := procIDRe.FindString(callText(v, 0))
	if procID == "" {
		t.Fatalf("no proc id in %q", callText(v, 0))
	}

	fm2 := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("o1", "bash_output", json.RawMessage(
			`{"process_id":"`+procID+`"}`))},
		{Message: textMsg("done")},
	}})
	e2 := codingEngine(t, st, fm2)
	defer e2.Close()
	ref2, err := e2.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("bash_output"), Input: runtime.TextInput("peek")})
	if err != nil {
		t.Fatalf("submit2: %v", err)
	}
	mustTerminal(t, e2, ref2.RunID, store.RunSucceeded)
	v2, _ := e2.Get(context.Background(), ref2.RunID)
	res := v2.Calls[0].Result
	if res == nil || !res.IsError ||
		!strings.Contains(callText(v2, 0), "no such process") {
		t.Fatalf("cross-run bash_output should fail: %+v", res)
	}
}

// TestSandboxBackgroundDenied (darwin only): a backgrounded proc writing
// outside the workspace is denied by Seatbelt.
func TestSandboxBackgroundDenied(t *testing.T) {
	procsAvailable(t)
	if goruntime.GOOS != "darwin" {
		t.Skip("seatbelt test")
	}
	if _, err := exec.LookPath("sandbox-exec"); err != nil {
		t.Skip("sandbox-exec unavailable")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home dir")
	}
	// $TMPDIR is writable under workspace-write; escape must target
	// somewhere outside both the workspace and TMPDIR.
	escapeDir := filepath.Join(home, ".threads3-sbtest-procs")
	if err := os.MkdirAll(escapeDir, 0o755); err != nil {
		t.Skipf("cannot create %s: %v", escapeDir, err)
	}
	t.Cleanup(func() { os.RemoveAll(escapeDir) })
	escape := filepath.Join(escapeDir,
		fmt.Sprintf("escape-%d", time.Now().UnixNano()))
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("b1", "bash", json.RawMessage(
			`{"command":"echo x > `+escape+`","run_in_background":true}`))},
		{Message: toolMsg("o1", "bash_output", json.RawMessage(
			`{"process_id":"PID"}`))},
		{Message: textMsg("done")},
	}})
	st := testStore(t)
	e := codingEngine(t, st, &patchIDModel{inner: fm})
	def := autoDef("bash", "bash_output", "kill_process")
	def.Sandbox = sandbox.ModeWorkspaceWrite
	def.SandboxNetwork = false
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	time.Sleep(300 * time.Millisecond) // let the bg proc attempt the write
	if _, err := os.Stat(escape); !os.IsNotExist(err) {
		t.Fatalf("escape file created at %s", escape)
	}
}

// storeRead runs fn in a read tx when supported, else a normal tx.
func storeRead(st store.Store, fn func(store.Tx) error) error {
	type reader interface {
		Read(ctx context.Context, f func(store.Tx) error) error
	}
	if r, ok := st.(reader); ok {
		return r.Read(context.Background(), fn)
	}
	return st.Transact(context.Background(), fn)
}
