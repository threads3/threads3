package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/client"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/server"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

const testToken = "test-token"

func textMsg(text string) *schema.Message {
	return &schema.Message{
		ID: "m-" + text, Role: schema.RoleAssistant,
		Content:    []schema.Block{{Type: schema.BlockText, Text: text}},
		StopReason: schema.StopEndTurn,
		Usage:      &schema.Usage{Known: true},
	}
}

func toolMsg(callID, name string, input json.RawMessage) *schema.Message {
	return &schema.Message{
		ID: "m-" + callID, Role: schema.RoleAssistant,
		Content: []schema.Block{{
			Type: schema.BlockToolUse, ToolCallID: callID,
			ToolName: name, Input: input}},
		StopReason: schema.StopToolUse,
		Usage:      &schema.Usage{Known: true},
	}
}

func newFixture(t *testing.T, steps []fake.Step, tools ...tool.Tool) (*runtime.Engine, http.Handler, *client.Client) {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	reg := tool.NewRegistry()
	for _, tt := range tools {
		if err := reg.Register(tt); err != nil {
			t.Fatal(err)
		}
	}
	fm := fake.New(fake.Config{Steps: steps})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm},
		Tools:  reg, Workdir: t.TempDir(),
		Retry: model.RetryConfig{MaxAttempts: 3,
			BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond,
			Sleep: func(context.Context, time.Duration) error { return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	var names []string
	for _, tt := range tools {
		names = append(names, tt.Spec().Name)
	}
	h := server.New(server.Config{
		Engine: e, Token: testToken,
		Agents: map[string]agent.Definition{"coding": {
			Name: "coding", Tools: names, Model: "fake",
			Policy: policy.Config{Mode: policy.ModeSuggest},
		}},
		PingInterval: 20 * time.Millisecond,
	})
	return e, h, nil
}

func serve(t *testing.T, h http.Handler) (*httptest.Server, *client.Client) {
	t.Helper()
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts, client.New(ts.URL, testToken)
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

func waitStatus(t *testing.T, c *client.Client, runID, want string) runtime.RunView {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		v, err := c.Get(ctx(t), runID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if v.Record.Status == want || store.TerminalRun(v.Record.Status) {
			return v
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: status %s, want %s", v.Record.Status, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func codingDef(tools ...string) agent.Definition {
	return agent.Definition{
		Name: "coding", Tools: tools, Model: "fake",
		Policy: policy.Config{Mode: policy.ModeSuggest}}
}

func echoTool() tool.Tool {
	return tool.Func(tool.Spec{Name: "echo", Version: "1",
		Effect: tool.EffectReadOnly, Description: "t"},
		func(c context.Context, cl tool.Call) (tool.Result, error) {
			return tool.TextResult("echo-ok", false), nil
		})
}

func TestClientSubmitGetList(t *testing.T) {
	_, h, _ := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}, echoTool())
	_, c := serve(t, h)

	ref, err := c.Submit(ctx(t), runtime.SubmitRequest{
		RequestID:  "k1",
		Definition: codingDef("echo"),
		Input:      runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	v := waitStatus(t, c, ref.RunID, store.RunSucceeded)
	if v.Record.Result != "done" {
		t.Fatalf("result = %q", v.Record.Result)
	}
	// Idempotent replay → same run id.
	ref2, err := c.Submit(ctx(t), runtime.SubmitRequest{
		RequestID:  "k1",
		Definition: codingDef("echo"),
		Input:      runtime.TextInput("go")})
	if err != nil || ref2.RunID != ref.RunID {
		t.Fatalf("replay: %v %+v", err, ref2)
	}
	// Same key + different body → state_conflict, preserved as
	// *schema.Error.
	_, err = c.Submit(ctx(t), runtime.SubmitRequest{
		RequestID:  "k1",
		Definition: codingDef("echo"),
		Input:      runtime.TextInput("different")})
	var se *schema.Error
	if !errors.As(err, &se) || se.Code != schema.CodeStateConflict {
		t.Fatalf("conflict err = %v", err)
	}
	runs, err := c.ListRuns(ctx(t), 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("list: %v %d", err, len(runs))
	}
}

func TestClientWatchFull(t *testing.T) {
	_, h, _ := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}, echoTool())
	_, c := serve(t, h)
	ref, err := c.Submit(ctx(t), runtime.SubmitRequest{
		Definition: codingDef("echo"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	waitStatus(t, c, ref.RunID, store.RunSucceeded)

	ch, err := c.Watch(ctx(t), ref.RunID, 0)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	var seqs []int64
	var sawFinish bool
	for ev := range ch {
		if ev.Seq > 0 {
			seqs = append(seqs, ev.Seq)
		}
		if ev.Type == schema.EventRunFinished {
			sawFinish = true
		}
	}
	if !sawFinish {
		t.Fatal("stream ended without run.finished")
	}
	if len(seqs) == 0 || seqs[0] != 1 {
		t.Fatalf("seqs = %v", seqs)
	}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] != seqs[i-1]+1 {
			t.Fatalf("gap/dup in seqs %v", seqs)
		}
	}
}

// dropWriter passes through n writes then hijacks and closes the
// connection, simulating a mid-stream server drop.
type dropWriter struct {
	http.ResponseWriter
	n int
}

func (d *dropWriter) Write(b []byte) (int, error) {
	if d.n <= 0 {
		if hj, ok := d.ResponseWriter.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err == nil {
				conn.Close()
			}
		}
		return 0, errors.New("connection dropped")
	}
	d.n--
	return d.ResponseWriter.Write(b)
}

func (d *dropWriter) Flush() {
	if d.n > 0 {
		if f, ok := d.ResponseWriter.(http.Flusher); ok {
			f.Flush()
		}
	}
}

func (d *dropWriter) Unwrap() http.ResponseWriter { return d.ResponseWriter }

// TestClientWatchDropReconnect drops the first SSE connection after two
// writes; the client must reconnect with Last-Event-ID and stream the
// remainder without gaps or duplicates.
func TestClientWatchDropReconnect(t *testing.T) {
	e, h, _ := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}, echoTool())
	_ = e
	var dropped atomic.Bool
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/events") &&
			r.Header.Get("Accept") == "text/event-stream" &&
			dropped.CompareAndSwap(false, true) {
			h.ServeHTTP(&dropWriter{ResponseWriter: w, n: 2}, r)
			return
		}
		h.ServeHTTP(w, r)
	})
	_, c := serve(t, wrapped)

	ref, err := c.Submit(ctx(t), runtime.SubmitRequest{
		Definition: codingDef("echo"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	waitStatus(t, c, ref.RunID, store.RunSucceeded)

	ch, err := c.Watch(ctx(t), ref.RunID, 0)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	var seqs []int64
	var sawFinish bool
	for ev := range ch {
		if ev.Seq > 0 {
			seqs = append(seqs, ev.Seq)
		}
		if ev.Type == schema.EventRunFinished {
			sawFinish = true
		}
	}
	if !dropped.Load() {
		t.Fatal("drop never triggered")
	}
	if !sawFinish {
		t.Fatal("stream ended without run.finished after reconnect")
	}
	if len(seqs) == 0 || seqs[0] != 1 {
		t.Fatalf("seqs = %v", seqs)
	}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] != seqs[i-1]+1 {
			t.Fatalf("gap/dup after reconnect: %v", seqs)
		}
	}
}

func TestClientDecideAndCancel(t *testing.T) {
	gate := tool.Func(tool.Spec{Name: "gate", Version: "1",
		Effect: tool.EffectExec, Description: "t"},
		func(c context.Context, cl tool.Call) (tool.Result, error) {
			return tool.TextResult("ran", false), nil
		})
	_, h, _ := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "gate", json.RawMessage(`{"a":1}`))},
		{Message: textMsg("done")},
	}, gate)
	_, c := serve(t, h)

	ref, err := c.Submit(ctx(t), runtime.SubmitRequest{
		Definition: codingDef("gate"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	v := waitStatus(t, c, ref.RunID, store.RunWaiting)
	if len(v.Pending) != 1 {
		t.Fatalf("pending = %d", len(v.Pending))
	}
	pend := v.Pending[0]
	// Args-hash mismatch → conflict.
	err = c.Decide(ctx(t), runtime.Decision{
		CallID: pend.CallID, Approve: true, ExpectedArgsHash: "nope"})
	var se *schema.Error
	if !errors.As(err, &se) || se.Code != schema.CodeStateConflict {
		t.Fatalf("hash mismatch err = %v", err)
	}
	// Approve with the right hash.
	if err := c.Decide(ctx(t), runtime.Decision{
		CallID: pend.CallID, Approve: true,
		ExpectedArgsHash: pend.ArgsHash}); err != nil {
		t.Fatalf("decide: %v", err)
	}
	v = waitStatus(t, c, ref.RunID, store.RunSucceeded)
	if v.Record.Status != store.RunSucceeded {
		t.Fatalf("status = %s", v.Record.Status)
	}

	// Steer/Enqueue/Cancel error paths surface schema codes.
	err = c.Cancel(ctx(t), "run-nonexistent")
	if !errors.As(err, &se) || se.Code != schema.CodeNotFound {
		t.Fatalf("cancel err = %v", err)
	}
}

func TestClientUnauthorized(t *testing.T) {
	_, h, _ := newFixture(t, []fake.Step{{Message: textMsg("x")}})
	ts, _ := serve(t, h)
	bad := client.New(ts.URL, "wrong-token")
	_, err := bad.ListRuns(ctx(t), 10)
	var se *schema.Error
	if !errors.As(err, &se) || se.Code != schema.CodeUnauthorized {
		t.Fatalf("unauthorized err = %v", err)
	}
}

// WatchTree streams a sub-agent's events with their path (design 22 F5).
func TestClientWatchTree(t *testing.T) {
	e, h, _ := newFixture(t, []fake.Step{
		{Message: toolMsg("t1", "task", json.RawMessage(`{"description":"look into the child side","prompt":"kid"}`))},
		{Message: textMsg("child says hi")},
		{Message: textMsg("parent done")},
	})
	_, c := serve(t, h)
	def := codingDef("task")
	def.Policy = policy.Config{Mode: policy.ModeFullAuto}
	ref, err := e.Submit(ctx(t), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := c.WatchTree(ctx(t), ref.RunID, 0)
	if err != nil {
		t.Fatal(err)
	}
	child, root := false, false
	for ev := range ch {
		if ev.Type == schema.EventRunFinished {
			if len(ev.Path) == 1 && ev.Path[0] == "t1" {
				child = true
			} else if ev.RunID == ref.RunID {
				root = true
			}
		}
	}
	if !child || !root {
		t.Fatalf("child %v root %v", child, root)
	}
}
