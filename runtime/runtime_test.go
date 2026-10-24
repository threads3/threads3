package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// --- helpers ------------------------------------------------------------------

// testStore supplies the store backend for the runtime suite: SQLite by
// default, PostgreSQL (isolated schema per test) when THREADS3_PG_DSN is
// set — pgtest.sh uses that to run the whole suite against real PG.
func testStore(t *testing.T) store.Store {
	t.Helper()
	if dsn := os.Getenv("THREADS3_PG_DSN"); dsn != "" {
		return pgTestStore(t, dsn)
	}
	if dsn := os.Getenv("THREADS3_MYSQL_DSN"); dsn != "" {
		return mysqlTestStore(t, dsn)
	}
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func fastRetry() model.RetryConfig {
	return model.RetryConfig{MaxAttempts: 3,
		BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond,
		Sleep: func(context.Context, time.Duration) error { return nil }}
}

func newEngine(t *testing.T, st store.Store, m model.Model, reg *tool.Registry) *runtime.Engine {
	t.Helper()
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": m},
		Tools:  reg, Workdir: t.TempDir(), Retry: fastRetry(),
	}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.New: %v", err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func regWith(t *testing.T, tools ...tool.Tool) *tool.Registry {
	t.Helper()
	r := tool.NewRegistry()
	for _, tt := range tools {
		if err := r.Register(tt); err != nil {
			t.Fatalf("register %s: %v", tt.Spec().Name, err)
		}
	}
	return r
}

func funcTool(name string, eff tool.Effect, fn func(ctx context.Context, c tool.Call) (tool.Result, error)) tool.Tool {
	return tool.Func(tool.Spec{
		Name: name, Version: "1", Effect: eff, Description: "test tool",
	}, fn)
}

func autoDef(tools ...string) agent.Definition {
	return agent.Definition{
		Name: "t", Instructions: "test",
		Tools: tools, Model: "fake",
		Policy: policy.Config{Mode: policy.ModeFullAuto},
	}
}

func suggestDef(tools ...string) agent.Definition {
	return agent.Definition{
		Name: "t", Instructions: "test",
		Tools: tools, Model: "fake",
		Policy: policy.Config{Mode: policy.ModeSuggest},
	}
}

func textMsg(text string) *schema.Message {
	return &schema.Message{
		ID: "m-" + text, Role: schema.RoleAssistant,
		Content:    []schema.Block{{Type: schema.BlockText, Text: text}},
		StopReason: schema.StopEndTurn,
	}
}

func toolMsg(callID, name string, input json.RawMessage) *schema.Message {
	return &schema.Message{
		ID: "m-" + callID, Role: schema.RoleAssistant,
		Content: []schema.Block{{
			Type: schema.BlockToolUse, ToolCallID: callID,
			ToolName: name, Input: input}},
		StopReason: schema.StopToolUse,
	}
}

func waitCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// assertProtocolValid checks the message log is provider-valid: every
// tool_use in an assistant message is answered by a tool_result in the
// immediately following user message, and no two consecutive messages
// have the same role.
func assertProtocolValid(t *testing.T, msgs []schema.Message) {
	t.Helper()
	if err := runtime.ValidateProtocol(msgs); err != nil {
		t.Fatal(err)
	}
}

func viewMessages(v runtime.RunView) []schema.Message {
	var out []schema.Message
	for _, mr := range v.Messages {
		out = append(out, mr.Message)
	}
	return out
}

func mustTerminal(t *testing.T, e *runtime.Engine, runID, want string) store.RunRecord {
	t.Helper()
	v, err := e.WaitTerminal(waitCtx(t), runID)
	if err != nil {
		t.Fatalf("WaitTerminal: %v", err)
	}
	if v.Record.Status != want {
		t.Fatalf("status = %s, want %s (err=%+v)", v.Record.Status, want, v.Record.Error)
	}
	return v.Record
}

// --- tests --------------------------------------------------------------------

// TestClosedLoop covers the basic closed loop: text in → tool_use →
// tool_result → final text → succeeded.
func TestClosedLoop(t *testing.T) {
	var ran atomic.Int32
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		ran.Add(1)
		return tool.TextResult("echo-ok", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{"x":1}`))},
		{Message: textMsg("done-answer")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, echo))

	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("echo"), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if rec.Result != "done-answer" {
		t.Fatalf("result %q", rec.Result)
	}
	if ran.Load() != 1 {
		t.Fatalf("tool executions = %d", ran.Load())
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	// user, assistant(tool_use), user(tool_result), assistant(text)
	if len(v.Messages) != 4 {
		t.Fatalf("messages = %d, want 4", len(v.Messages))
	}
	assertProtocolValid(t, viewMessages(v))
	if len(v.Calls) != 1 || v.Calls[0].Status != store.CallSucceeded {
		t.Fatalf("calls = %+v", v.Calls)
	}
}

// TestSubmitDedup is T01: the same RequestID replays the stored RunRef; a
// different payload under the same key fails with state_conflict.
func TestSubmitDedup(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("ok")}}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t))

	req := runtime.SubmitRequest{RequestID: "r-1",
		Definition: autoDef(), Input: runtime.TextInput("hi")}
	r1, err := e.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("submit1: %v", err)
	}
	r2, err := e.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("submit2: %v", err)
	}
	if r1 != r2 {
		t.Fatalf("dedup returned different ref %+v vs %+v", r1, r2)
	}
	req.Input = runtime.TextInput("different")
	if _, err := e.Submit(context.Background(), req); schema.CodeOf(err) != schema.CodeStateConflict {
		t.Fatalf("different payload: err = %v, want state_conflict", err)
	}
	mustTerminal(t, e, r1.RunID, store.RunSucceeded)
}

// TestCloseBeforeExecution is T02/T03: closing the engine before the run
// executes leaves it non-terminal; the next engine recovers and completes it.
func TestCloseBeforeExecution(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("after-reopen")}}})
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  tool.NewRegistry(), Workdir: t.TempDir(), Retry: fastRetry(),
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new1: %v", err)
	}
	ref, err := e1.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	e1.Close() // close immediately; the run may or may not have run

	// Whatever happened, reopening drives the run to a terminal state.
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new2: %v", err)
	}
	defer e2.Close()
	rec := mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	if rec.Result != "after-reopen" {
		t.Fatalf("result %q", rec.Result)
	}
}

// TestCrashDispatching is T05: a crash right after a workspace_write call is
// marked dispatching leaves it unknown and parks the run in
// waiting(reconcile); a read_only call in the same batch is re-executed
// automatically; ResolveOperation(mark_failed) lets the run finish.
func TestCrashDispatching(t *testing.T) {
	var writeExec, readExec atomic.Int32
	dispatched := make(chan string, 4)
	started := make(chan struct{}, 1)

	writeTool := funcTool("wt", tool.EffectWorkspaceWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		writeExec.Add(1)
		started <- struct{}{}
		<-ctx.Done() // mid-execution when the engine is killed
		return tool.Result{}, ctx.Err()
	})
	readTool := funcTool("rd", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		readExec.Add(1)
		return tool.TextResult("read", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: &schema.Message{
			ID: "both", Role: schema.RoleAssistant,
			Content: []schema.Block{
				{Type: schema.BlockToolUse, ToolCallID: "w1",
					ToolName: "wt", Input: json.RawMessage(`{"p":"f.txt"}`)},
				{Type: schema.BlockToolUse, ToolCallID: "r1",
					ToolName: "rd", Input: json.RawMessage(`{}`)}},
			StopReason: schema.StopToolUse}},
		{Message: textMsg("recovered-final")},
	}})
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models:  map[string]model.Model{"fake": fm},
		Tools:   regWith(t, writeTool, readTool),
		Workdir: t.TempDir(), Retry: fastRetry(),
	}
	cfg.SetCrashAfterDispatch(func(runID, callID string) {
		if callID == "w1" {
			dispatched <- callID
		}
	})
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new1: %v", err)
	}
	ref, err := e1.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("wt", "rd"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	// Wait for w1 to enter dispatching and actually start executing, then
	// "kill" the engine — the result is never persisted.
	select {
	case <-dispatched:
	case <-time.After(10 * time.Second):
		t.Fatal("w1 never dispatched")
	}
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("w1 never started executing")
	}
	e1.Close()

	// The write tool ran exactly once; its result was lost with the crash.
	if writeExec.Load() != 1 {
		t.Fatalf("write executions = %d, want 1", writeExec.Load())
	}

	// Reopen: recovery runs inside runtime.New.
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new2: %v", err)
	}
	defer e2.Close()

	v, err := e2.Wait(waitCtx(t), ref.RunID)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	var wCall, rCall *store.CallRecord
	for i := range v.Calls {
		switch v.Calls[i].CallID {
		case "w1":
			wCall = &v.Calls[i]
		case "r1":
			rCall = &v.Calls[i]
		}
	}
	if wCall == nil || wCall.Status != store.CallUnknown {
		t.Fatalf("w1 status = %+v, want unknown", wCall)
	}
	if v.Record.Status != store.RunWaiting || v.Record.WaitReason != store.WaitReconcile {
		t.Fatalf("run = %s/%s, want waiting/reconcile",
			v.Record.Status, v.Record.WaitReason)
	}
	_ = rCall // r1 stays prepared; it executes after reconcile below

	// Resolve the unknown call; the run resumes, re-executes r1 and finishes.
	if _, err := e2.ResolveOperation(context.Background(), runtime.Resolution{
		CallID: "w1", Action: "abandon", Note: "asserted crash"}); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	if readExec.Load() != 1 {
		t.Fatalf("read executions = %d, want 1 (auto re-executed)", readExec.Load())
	}
	v2, _ := e2.Get(context.Background(), ref.RunID)
	for _, c := range v2.Calls {
		if c.CallID == "w1" && c.Status != store.CallFailed {
			t.Fatalf("w1 after resolve = %s", c.Status)
		}
	}
	assertProtocolValid(t, viewMessages(v2))
}

// TestPartialArgsNotExecuted is T07: a stream cut mid tool-call args is a
// retryable error; nothing executes; the retry carries complete args.
func TestPartialArgsNotExecuted(t *testing.T) {
	var execs atomic.Int32
	var gotInput atomic.Value
	tt := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		execs.Add(1)
		gotInput.Store(string(c.Input))
		return tool.TextResult("ok", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Deltas: []model.StreamEvent{
			{Type: model.EventToolCallDelta, Index: 0,
				ToolCallID: "c1", ToolName: "echo", Delta: `{"x":"par`},
		}, Err: schema.Errorf(schema.CodeProviderUnavailable, "cut mid-args")},
		{Message: toolMsg("c1", "echo", json.RawMessage(`{"x":"complete"}`))},
		{Message: textMsg("final")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, tt))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("echo"), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if execs.Load() != 1 {
		t.Fatalf("executions = %d, want 1", execs.Load())
	}
	if got := gotInput.Load(); got != `{"x":"complete"}` {
		t.Fatalf("tool input = %v", got)
	}
}

// TestDuplicateResultSave is T08: saving a result for an attempt that was
// already consumed is a no-op (dup=true).
func TestDuplicateResultSave(t *testing.T) {
	tt := funcTool("echo", tool.EffectReadOnly,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, tt))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("echo"), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)

	err = st.Transact(context.Background(), func(tx store.Tx) error {
		dup, err := tx.Calls().SaveResult(context.Background(), "local", "c1", 1,
			&tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "dup"}}},
			store.CallSucceeded, "replay")
		if err != nil {
			return err
		}
		if !dup {
			return errors.New("second SaveResult should be dup")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("transact: %v", err)
	}
}

// TestConcurrentDecide is T09: two concurrent deciders on one approval —
// exactly one wins; the loser sees state_conflict.
func TestConcurrentDecide(t *testing.T) {
	danger := funcTool("danger", tool.EffectWorkspaceWrite,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("did", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "danger", json.RawMessage(`{"p":"x"}`))},
		{Message: textMsg("post-approval")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, danger))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: suggestDef("danger"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	v, err := e.Wait(waitCtx(t), ref.RunID)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if v.Record.Status != store.RunWaiting || v.Record.WaitReason != store.WaitApproval {
		t.Fatalf("status = %s/%s, want waiting/approval",
			v.Record.Status, v.Record.WaitReason)
	}
	if len(v.Pending) != 1 {
		t.Fatalf("pending = %d", len(v.Pending))
	}
	callID := v.Pending[0].CallID

	var ok, conflict atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := e.Decide(context.Background(), runtime.Decision{
				CallID: callID, Approve: true, Actor: "a"})
			switch schema.CodeOf(err) {
			case "":
				ok.Add(1)
			case schema.CodeStateConflict:
				conflict.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if ok.Load() != 1 || conflict.Load() != 1 {
		t.Fatalf("ok=%d conflict=%d, want 1/1", ok.Load(), conflict.Load())
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v2, _ := e.Get(context.Background(), ref.RunID)
	assertProtocolValid(t, viewMessages(v2))
}

// gateModel blocks the first Stream call until released, letting a steer
// land mid-flight (T12/T46). Later calls replay scripted messages.
type gateModel struct {
	mu      sync.Mutex
	reqs    []*model.Request
	msgs    []*schema.Message
	gate    chan struct{}
	entered chan struct{}
	n       int
}

func (m *gateModel) Info() model.Info {
	return model.Info{Provider: "gate", Model: "gate"}
}
func (m *gateModel) Capabilities() model.Capabilities { return model.Capabilities{} }

func (m *gateModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	m.mu.Lock()
	m.reqs = append(m.reqs, req)
	n := m.n
	m.n++
	m.mu.Unlock()
	if n == 0 {
		select {
		case m.entered <- struct{}{}:
		default:
		}
		select {
		case <-m.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if n >= len(m.msgs) {
		return nil, schema.Errorf(schema.CodeInternal, "no scripted msg")
	}
	return &gateStream{msg: m.msgs[n]}, nil
}

type gateStream struct {
	msg    *schema.Message
	done   bool
	closed bool
}

func (s *gateStream) Recv() (model.StreamEvent, error) {
	if s.done {
		return model.StreamEvent{}, io.EOF
	}
	s.done = true
	return model.StreamEvent{Type: model.EventMessageDone, Message: s.msg}, nil
}
func (s *gateStream) Close() error { s.closed = true; return nil }

// TestSteerDuringModelCall is T12/T46: a steer accepted while the model
// call is in flight discards that response; the retried request carries the
// steer text.
func TestSteerDuringModelCall(t *testing.T) {
	gm := &gateModel{
		msgs:    []*schema.Message{textMsg("DISCARDED"), textMsg("steered-final")},
		gate:    make(chan struct{}),
		entered: make(chan struct{}, 1),
	}
	st := testStore(t)
	e := newEngine(t, st, gm, regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("start")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	<-gm.entered // first model call is in flight

	if err := e.Steer(context.Background(), runtime.SteerInput{
		InputID: "st-1", RunID: ref.RunID,
		Content: runtime.TextInput("STEER_ME")}); err != nil {
		t.Fatalf("steer: %v", err)
	}
	close(gm.gate)

	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	gm.mu.Lock()
	defer gm.mu.Unlock()
	if len(gm.reqs) != 2 {
		t.Fatalf("model calls = %d, want 2", len(gm.reqs))
	}
	found := false
	for _, m := range gm.reqs[1].Messages {
		for _, b := range m.Content {
			if b.Text == "STEER_ME" {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("second request does not contain the steer text")
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	for _, mr := range v.Messages {
		for _, b := range mr.Message.Content {
			if b.Text == "DISCARDED" {
				t.Fatal("discarded response was persisted")
			}
		}
	}
	assertProtocolValid(t, viewMessages(v))
}

// TestEnqueueLifecycle covers T31/T32/T34: an enqueue during an active run
// waits, is auto-claimed after success; after a failure the task is held
// until ContinueTask claims it.
func TestEnqueueLifecycle(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("first")},
		{Message: textMsg("second")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("one")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	// Enqueue while the first run is active → no new run yet.
	r2, err := e.Enqueue(context.Background(), runtime.EnqueueInput{
		InputID: "en-1", TaskID: ref.TaskID,
		Content: runtime.TextInput("two")})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if r2.RunID != "" {
		t.Fatal("enqueue during an active run must not create a run")
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	// After success the queued input is claimed into a fresh run; a
	// deduplicated replay of the same input id is a no-op.
	if _, err := e.Enqueue(context.Background(), runtime.EnqueueInput{
		InputID: "en-1", TaskID: ref.TaskID,
		Content: runtime.TextInput("two")}); err != nil {
		t.Fatalf("enqueue dedup: %v", err)
	}
	// Wait for the follow-up run to exist and finish.
	deadline := time.Now().Add(15 * time.Second)
	var next store.RunRecord
	for {
		err := st.Transact(context.Background(), func(tx store.Tx) error {
			runs, err := tx.Runs().ListByTask(context.Background(), "local", ref.TaskID)
			if err != nil {
				return err
			}
			for _, r := range runs {
				if r.ID != ref.RunID {
					next = r
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if next.ID != "" || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if next.ID == "" {
		t.Fatal("enqueued input never produced a second run")
	}
	mustTerminal(t, e, next.ID, store.RunSucceeded)
}

// TestEnqueueAfterFailure is T32: a failed run holds the task; the queued
// enqueue stays parked until ContinueTask activates dispatch and claims it.
func TestEnqueueAfterFailure(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Err: schema.Errorf(schema.CodePolicyDenied, "denied")}, // non-retryable → failed
		{Message: textMsg("after-continue")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("one")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunFailed)

	r2, err := e.Enqueue(context.Background(), runtime.EnqueueInput{
		InputID: "en-2", TaskID: ref.TaskID,
		Content: runtime.TextInput("retry me")})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if r2.RunID != "" {
		t.Fatal("enqueue on held task must not create a run")
	}
	r3, err := e.ContinueTask(context.Background(), ref.TaskID)
	if err != nil {
		t.Fatalf("continue: %v", err)
	}
	if r3.RunID == "" {
		t.Fatal("continue did not claim the queued input")
	}
	mustTerminal(t, e, r3.RunID, store.RunSucceeded)
}

// TestWaitCtxNoCancel is T44: a Wait context expiring only aborts the
// wait — the run continues to completion.
func TestWaitCtxNoCancel(t *testing.T) {
	gm := &gateModel{
		msgs:    []*schema.Message{textMsg("done")},
		gate:    make(chan struct{}),
		entered: make(chan struct{}, 1),
	}
	st := testStore(t)
	e := newEngine(t, st, gm, regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	<-gm.entered
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := e.Wait(ctx, ref.RunID); err == nil {
		t.Fatal("wait should hit ctx deadline")
	}
	close(gm.gate)
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
}

// TestOneActiveRun is I01: a second Submit on a busy task fails task_busy.
func TestOneActiveRun(t *testing.T) {
	gm := &gateModel{
		msgs:    []*schema.Message{textMsg("done")},
		gate:    make(chan struct{}),
		entered: make(chan struct{}, 1),
	}
	st := testStore(t)
	e := newEngine(t, st, gm, regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("one")})
	if err != nil {
		t.Fatalf("submit1: %v", err)
	}
	<-gm.entered
	_, err = e.Submit(context.Background(), runtime.SubmitRequest{
		TaskID: ref.TaskID, Definition: autoDef(),
		Input: runtime.TextInput("two")})
	if schema.CodeOf(err) != schema.CodeTaskBusy {
		t.Fatalf("second submit err = %v, want task_busy", err)
	}
	close(gm.gate)
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
}

// TestCancelWhileWaiting: cancelling a run parked on approval finalizes it
// cancelled.
func TestCancelWhileWaiting(t *testing.T) {
	danger := funcTool("danger", tool.EffectWorkspaceWrite,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("did", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "danger", json.RawMessage(`{}`))},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, danger))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: suggestDef("danger"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	v, err := e.Wait(waitCtx(t), ref.RunID)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if v.Record.WaitReason != store.WaitApproval {
		t.Fatalf("not waiting for approval: %s", v.Record.Status)
	}
	if err := e.Cancel(context.Background(), ref.RunID); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunCancelled)
}

// TestCancelDuringTool: a long tool cancelled mid-execution finalizes the
// run cancelled promptly.
func TestCancelDuringTool(t *testing.T) {
	started := make(chan struct{}, 1)
	slow := funcTool("slow", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		started <- struct{}{}
		select {
		case <-ctx.Done():
			return tool.Result{}, ctx.Err()
		case <-time.After(60 * time.Second):
			return tool.TextResult("finished", false), nil
		}
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "slow", json.RawMessage(`{}`))},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, slow))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("slow"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("tool never started")
	}
	start := time.Now()
	if err := e.Cancel(context.Background(), ref.RunID); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	mustTerminal(t, e, ref.RunID, store.RunCancelled)
	if time.Since(start) > 10*time.Second {
		t.Fatal("cancel took too long")
	}
}

// TestWatchNoGaps: Watch(0) replays the full persisted log followed by live
// events — seqs are strictly increasing with no gaps and no duplicates.
func TestWatchNoGaps(t *testing.T) {
	echo := funcTool("echo", tool.EffectReadOnly,
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
		{Message: textMsg("fin")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, echo))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("echo"), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ch, err := e.Watch(ctx, ref.RunID, 0)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	var last int64
	seen := map[int64]bool{}
	finished := false
	for ev := range ch {
		if ev.Provisional || ev.Seq == 0 {
			continue // message.delta live-only events
		}
		if seen[ev.Seq] {
			t.Fatalf("duplicate seq %d", ev.Seq)
		}
		seen[ev.Seq] = true
		if ev.Seq != last+1 {
			t.Fatalf("gap: seq %d after %d", ev.Seq, last)
		}
		last = ev.Seq
		if ev.Type == schema.EventRunFinished {
			finished = true
		}
	}
	if !finished {
		t.Fatal("stream ended without run.finished")
	}
	if last == 0 {
		t.Fatal("no persisted events delivered")
	}
}

// TestSlowSubscriber: a subscriber that never drains must not stall the
// run — it still completes normally.
func TestSlowSubscriber(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("done")}}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := e.Watch(ctx, ref.RunID, 0); err != nil {
		t.Fatalf("watch: %v", err)
	}
	// Never read from the channel; the run must still complete.
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
}

// TestSteerDuringTool: a steer accepted while a tool is executing must not
// break message ordering — the tool_result message is appended first and
// the steer folds into it.
func TestSteerDuringTool(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	slow := funcTool("slow", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		started <- struct{}{}
		select {
		case <-gate:
			return tool.TextResult("tool-out", false), nil
		case <-ctx.Done():
			return tool.Result{}, ctx.Err()
		}
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "slow", json.RawMessage(`{}`))},
		{Message: textMsg("after-steer")},
	}})
	st := testStore(t)
	e := newEngine(t, st, fm, regWith(t, slow))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("slow"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	<-started // tool is executing

	if err := e.Steer(context.Background(), runtime.SteerInput{
		InputID: "st-1", RunID: ref.RunID,
		Content: runtime.TextInput("STEER_MID_TOOL")}); err != nil {
		t.Fatalf("steer: %v", err)
	}
	close(gate)
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)

	v, _ := e.Get(context.Background(), ref.RunID)
	msgs := viewMessages(v)
	assertProtocolValid(t, msgs)
	// The steer must appear in the user message that carries the
	// tool_result (folded), never between assistant tool_use and it.
	found := false
	for _, mr := range v.Messages {
		for _, b := range mr.Message.Content {
			if b.Text == "STEER_MID_TOOL" {
				found = true
				hasResult := false
				for _, b2 := range mr.Message.Content {
					if b2.Type == schema.BlockToolResult {
						hasResult = true
					}
				}
				if !hasResult {
					t.Fatal("steer text not folded into the tool_result message")
				}
			}
		}
	}
	if !found {
		t.Fatal("steer text never applied")
	}
	// The second model request must also be protocol-valid.
	reqs := fm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("model calls = %d", len(reqs))
	}
	assertProtocolValid(t, reqs[1].Messages)
}

// TestCloseDuringModelCall: Close mid-model-call must leave the run
// untouched (not cancelled); the next engine recovers and completes it.
func TestCloseDuringModelCall(t *testing.T) {
	gm := &gateModel{
		msgs:    []*schema.Message{textMsg("blocked"), textMsg("after-reopen")},
		gate:    make(chan struct{}),
		entered: make(chan struct{}, 1),
	}
	st := testStore(t)
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": gm},
		Tools:  tool.NewRegistry(), Workdir: t.TempDir(), Retry: fastRetry(),
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new1: %v", err)
	}
	ref, err := e1.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	<-gm.entered // model call in flight
	e1.Close()   // never close(gm.gate): the first call dies with the ctx

	// The run must not have been finalized by Close.
	rec, err := st.ReadRun(context.Background(), "local", ref.RunID)
	if err != nil {
		t.Fatalf("read run: %v", err)
	}
	if store.TerminalRun(rec.Status) {
		t.Fatalf("Close finalized run as %s; must stay live", rec.Status)
	}

	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new2: %v", err)
	}
	defer e2.Close()
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
}

// faultStore injects one error into the first Runs().Get inside a write
// transaction after it is armed — deterministic worker-boundary failure.
type faultStore struct {
	store.Store
	armed atomic.Bool
	fired atomic.Bool
}

func (f *faultStore) Transact(ctx context.Context, fn func(store.Tx) error) error {
	return f.Store.Transact(ctx, func(tx store.Tx) error {
		return fn(faultTx{tx, f})
	})
}

// Read keeps the engine's read path on the real store (unwrapped sqlTx).
func (f *faultStore) Read(ctx context.Context, fn func(store.Tx) error) error {
	if rt, ok := f.Store.(interface {
		Read(context.Context, func(store.Tx) error) error
	}); ok {
		return rt.Read(ctx, fn)
	}
	return f.Store.Transact(ctx, fn)
}

type faultTx struct {
	store.Tx
	f *faultStore
}

func (tx faultTx) Runs() store.RunTx { return faultRunTx{tx.Tx.Runs(), tx.f} }

type faultRunTx struct {
	store.RunTx
	f *faultStore
}

func (r faultRunTx) Get(ctx context.Context, scope, id string) (store.RunRecord, error) {
	if r.f.armed.Load() && r.f.fired.CompareAndSwap(false, true) {
		return store.RunRecord{}, errors.New("injected runs.get fault")
	}
	return r.RunTx.Get(ctx, scope, id)
}

// TestWorkerFaultFailsRun: an unexpected store error inside the worker
// must finalize the run failed rather than leave it orphaned in
// "running". The first Runs().Get inside a write tx after Submit is the
// worker's boundary — the fault lands there deterministically.
func TestWorkerFaultFailsRun(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("never")}}})
	st := testStore(t)
	fs := &faultStore{Store: st}
	cfg := runtime.Config{
		Store: fs, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  tool.NewRegistry(), Workdir: t.TempDir(), Retry: fastRetry(),
	}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { e.Close() })
	fs.armed.Store(true)
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef(), Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if rec.Error == nil {
		t.Fatal("no error info recorded")
	}
	t.Logf("run failed with code %s: %s", rec.Error.Code, rec.Error.Message)
}

// TestContinueSanitizesHistory: continuing a task whose previous
// (terminal) run ended with a dangling assistant tool_use must produce a
// protocol-valid copied history — synthetic tool_results close the
// tool_use and the new input merges into the trailing user message.
func TestContinueSanitizesHistory(t *testing.T) {
	st := testStore(t)
	// Craft a terminal run whose log ends mid-batch: user, then an
	// assistant tool_use with no tool_result.
	err := st.Transact(context.Background(), func(tx store.Tx) error {
		if _, err := tx.Tasks().Ensure(context.Background(), "local", "task-1"); err != nil {
			return err
		}
		run := store.RunRecord{
			Scope: "local", ID: "run-dead", TaskID: "task-1",
			Status: store.RunFailed, Version: 1,
			Definition: autoDef(), CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}
		if err := tx.Runs().Create(context.Background(), &run); err != nil {
			return err
		}
		if err := tx.Messages().Append(context.Background(), &store.MessageRecord{
			RunID: "run-dead", Seq: 1,
			Message: schema.Message{ID: "u1", Role: schema.RoleUser,
				Content: runtime.TextInput("first")},
		}); err != nil {
			return err
		}
		return tx.Messages().Append(context.Background(), &store.MessageRecord{
			RunID: "run-dead", Seq: 2,
			Message: *toolMsg("c1", "slow", json.RawMessage(`{}`)),
		})
	})
	if err != nil {
		t.Fatalf("craft: %v", err)
	}

	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("continued-ok")}}})
	e := newEngine(t, st, fm, regWith(t))
	ref2, err := e.Submit(context.Background(), runtime.SubmitRequest{
		TaskID: "task-1", Definition: autoDef(),
		Input: runtime.TextInput("second")})
	if err != nil {
		t.Fatalf("submit2: %v", err)
	}
	mustTerminal(t, e, ref2.RunID, store.RunSucceeded)

	v, _ := e.Get(context.Background(), ref2.RunID)
	msgs := viewMessages(v)
	assertProtocolValid(t, msgs)
	foundSynth := false
	for _, m := range msgs {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult &&
				strings.Contains(firstText(b.Content), "interrupted") {
				foundSynth = true
			}
		}
	}
	if !foundSynth {
		t.Fatal("no synthetic tool_result for the interrupted call")
	}
	// The second model request carries the same sanitized log.
	reqs := fm.Requests()
	if len(reqs) >= 1 {
		assertProtocolValid(t, reqs[len(reqs)-1].Messages)
	}
}

func firstText(blocks []schema.Block) string {
	for _, b := range blocks {
		if b.Type == schema.BlockText {
			return b.Text
		}
	}
	return ""
}
