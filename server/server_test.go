package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/memory"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/server"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/trigger"
)

const testToken = "test-token"

// fixture bundles an engine, model, tool and the test server.
type fixture struct {
	t   *testing.T
	e   *runtime.Engine
	fm  *fake.Model
	st  store.Store
	ts  *httptest.Server
	cfg server.Config
}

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

func newFixture(t *testing.T, steps []fake.Step, tools ...tool.Tool) *fixture {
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

	def := agent.Definition{
		Name: "coding", Instructions: "test",
		Tools:  toolNames(tools),
		Policy: policy.Config{Mode: policy.ModeSuggest},
	}
	cfg := server.Config{
		Engine: e, Agents: map[string]agent.Definition{"coding": def},
		Token:        testToken,
		CORSOrigins:  []string{"https://ok.example"},
		PingInterval: 50 * time.Millisecond,
	}
	ts := httptest.NewServer(server.New(cfg))
	t.Cleanup(ts.Close)
	return &fixture{t: t, e: e, fm: fm, st: st, ts: ts, cfg: cfg}
}

func toolNames(tools []tool.Tool) []string {
	var out []string
	for _, tt := range tools {
		out = append(out, tt.Spec().Name)
	}
	return out
}

func (f *fixture) req(method, path string, body any, headers map[string]string) (*http.Response, []byte) {
	f.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	r, err := http.NewRequest(method, f.ts.URL+path, rd)
	if err != nil {
		f.t.Fatal(err)
	}
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		f.t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, b
}

func (f *fixture) auth() map[string]string {
	return map[string]string{"Authorization": "Bearer " + testToken}
}

// submit posts a run and returns the parsed RunRef.
func (f *fixture) submit(input any, key string) runtime.RunRef {
	f.t.Helper()
	body := map[string]any{"agent": "coding", "input": input}
	h := f.auth()
	if key != "" {
		h["Idempotency-Key"] = key
	}
	resp, b := f.req(http.MethodPost, "/v1/runs", body, h)
	if resp.StatusCode != http.StatusCreated {
		f.t.Fatalf("submit: %d %s", resp.StatusCode, b)
	}
	var ref runtime.RunRef
	if err := json.Unmarshal(b, &ref); err != nil {
		f.t.Fatal(err)
	}
	return ref
}

// waitStatus polls Get until the run reaches status (or is terminal).
func (f *fixture) waitStatus(runID, want string) runtime.RunView {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, b := f.req(http.MethodGet, "/v1/runs/"+runID, nil, f.auth())
		if resp.StatusCode != 200 {
			f.t.Fatalf("get: %d %s", resp.StatusCode, b)
		}
		var v runtime.RunView
		json.Unmarshal(b, &v)
		if v.Record.Status == want || store.TerminalRun(v.Record.Status) {
			return v
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("timed out waiting for %s (now %s)", want, v.Record.Status)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRunLifecycle(t *testing.T) {
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1",
		Effect: tool.EffectReadOnly, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("echo-ok", false), nil
		})
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{"x":1}`))},
		{Message: textMsg("done")},
	}, echo)

	ref := f.submit("list files", "k1")
	v := f.waitStatus(ref.RunID, store.RunSucceeded)
	if v.Record.Status != store.RunSucceeded {
		t.Fatalf("status = %s", v.Record.Status)
	}

	// Idempotent replay: same key + same body → same run.
	h := f.auth()
	h["Idempotency-Key"] = "k1"
	resp, b := f.req(http.MethodPost, "/v1/runs",
		map[string]any{"agent": "coding", "input": "list files"}, h)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("replay: %d %s", resp.StatusCode, b)
	}
	var ref2 runtime.RunRef
	json.Unmarshal(b, &ref2)
	if ref2.RunID != ref.RunID {
		t.Fatalf("idempotent replay created %s, want %s", ref2.RunID, ref.RunID)
	}
	// Same key + different body → 409.
	resp, b = f.req(http.MethodPost, "/v1/runs",
		map[string]any{"agent": "coding", "input": "different"}, h)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("conflict: %d %s", resp.StatusCode, b)
	}
	var env struct {
		Error struct {
			Code      string `json:"code"`
			Retryable bool   `json:"retryable"`
		} `json:"error"`
		RequestID string `json:"request_id"`
	}
	json.Unmarshal(b, &env)
	if env.Error.Code != "state_conflict" || env.RequestID == "" {
		t.Fatalf("envelope = %s", b)
	}

	// List runs.
	resp, b = f.req(http.MethodGet, "/v1/runs?limit=10", nil, f.auth())
	if resp.StatusCode != 200 {
		t.Fatalf("list: %d", resp.StatusCode)
	}
	var list struct {
		Runs []store.RunRecord `json:"runs"`
	}
	json.Unmarshal(b, &list)
	if len(list.Runs) != 1 || list.Runs[0].ID != ref.RunID {
		t.Fatalf("list = %+v", list.Runs)
	}
}

func TestInputStringAndBlocks(t *testing.T) {
	f := newFixture(t, []fake.Step{
		{Message: textMsg("a")}, {Message: textMsg("b")},
	})
	// String input.
	ref := f.submit("hello", "")
	f.waitStatus(ref.RunID, store.RunSucceeded)
	// Block array input.
	resp, b := f.req(http.MethodPost, "/v1/runs", map[string]any{
		"agent": "coding",
		"input": []map[string]any{{"type": "text", "text": "hi"}},
	}, f.auth())
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("blocks submit: %d %s", resp.StatusCode, b)
	}
}

func TestSSEStream(t *testing.T) {
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1",
		Effect: tool.EffectReadOnly, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ok", false), nil
		})
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "echo", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}, echo)
	ref := f.submit("go", "")
	f.waitStatus(ref.RunID, store.RunSucceeded)

	readStream := func(after string) (events []sseRecord, seqs []int64) {
		url := f.ts.URL + "/v1/runs/" + ref.RunID + "/events"
		r, _ := http.NewRequest(http.MethodGet, url, nil)
		r.Header.Set("Authorization", "Bearer "+testToken)
		r.Header.Set("Accept", "text/event-stream")
		if after != "" {
			r.Header.Set("Last-Event-ID", after)
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			f.t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			f.t.Fatalf("sse: %d", resp.StatusCode)
		}
		sc := bufio.NewScanner(resp.Body)
		var cur sseRecord
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == "":
				if cur.data != "" {
					events = append(events, cur)
					var n int64
					fmt.Sscanf(cur.id, "%d", &n)
					if n > 0 {
						seqs = append(seqs, n)
					}
				}
				cur = sseRecord{}
			case strings.HasPrefix(line, ":"):
				// ping comment
			case strings.HasPrefix(line, "id: "):
				cur.id = line[4:]
			case strings.HasPrefix(line, "event: "):
				cur.event = line[7:]
			case strings.HasPrefix(line, "data: "):
				cur.data = line[6:]
			}
		}
		return events, seqs
	}

	events, seqs := readStream("")
	if len(events) == 0 {
		t.Fatal("no events")
	}
	var types []string
	var sawFinish bool
	for _, ev := range events {
		types = append(types, ev.event)
		if ev.event == schema.EventRunFinished {
			sawFinish = true
		}
	}
	if !sawFinish {
		t.Fatalf("no run.finished in %v", types)
	}
	if len(seqs) == 0 || seqs[0] != 1 {
		t.Fatalf("first seqs = %v", seqs)
	}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] != seqs[i-1]+1 {
			t.Fatalf("non-contiguous seqs %v", seqs)
		}
	}

	// Reconnect from the middle: no gaps or duplicates in the tail.
	mid := seqs[len(seqs)/2]
	tail, tailSeqs := readStream(fmt.Sprint(mid))
	if len(tailSeqs) == 0 || tailSeqs[0] != mid+1 {
		t.Fatalf("resume seqs = %v, want start at %d", tailSeqs, mid+1)
	}
	for i := 1; i < len(tailSeqs); i++ {
		if tailSeqs[i] != tailSeqs[i-1]+1 {
			t.Fatalf("gap in resumed seqs %v", tailSeqs)
		}
	}
	last := tail[len(tail)-1]
	if last.event != schema.EventRunFinished {
		t.Fatalf("resumed stream did not end at run.finished: %v", last.event)
	}
}

type sseRecord struct{ id, event, data string }

func TestRunHistory(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("done")}})
	ref := f.submit("go", "")
	f.waitStatus(ref.RunID, store.RunSucceeded)
	resp, b := f.req(http.MethodGet, "/v1/runs/"+ref.RunID+"/history", nil, f.auth())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("history: %d %s", resp.StatusCode, b)
	}
	var out struct {
		Points []runtime.HistoryPoint `json:"points"`
	}
	json.Unmarshal(b, &out)
	if len(out.Points) != 1 || out.Points[0].Kind != runtime.HistoryUser || out.Points[0].Summary != "go" || !out.Points[0].Forkable {
		t.Fatalf("points = %s", b)
	}
}

func TestEventsJSONPaging(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("done")}})
	ref := f.submit("go", "")
	f.waitStatus(ref.RunID, store.RunSucceeded)

	resp, b := f.req(http.MethodGet,
		"/v1/runs/"+ref.RunID+"/events?after_seq=0", nil, f.auth())
	if resp.StatusCode != 200 {
		t.Fatalf("events: %d %s", resp.StatusCode, b)
	}
	var page struct {
		Events  []schema.Event `json:"events"`
		NextSeq int64          `json:"next_seq"`
	}
	json.Unmarshal(b, &page)
	if len(page.Events) == 0 || page.NextSeq == 0 {
		t.Fatalf("page = %s", b)
	}
	// after_seq pages forward.
	resp, b = f.req(http.MethodGet,
		fmt.Sprintf("/v1/runs/%s/events?after_seq=%d", ref.RunID, page.NextSeq),
		nil, f.auth())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("after_seq page: %d %s", resp.StatusCode, b)
	}
	json.Unmarshal(b, &page)
	if len(page.Events) != 0 {
		t.Fatalf("expected empty tail page, got %d", len(page.Events))
	}
}

func TestApprovalViaHTTP(t *testing.T) {
	gate := tool.Func(tool.Spec{Name: "gate", Version: "1",
		Effect: tool.EffectExec, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ran", false), nil
		})
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "gate", json.RawMessage(`{"a":1}`))},
		{Message: textMsg("done")},
	}, gate)
	ref := f.submit("go", "")
	v := f.waitStatus(ref.RunID, store.RunWaiting)
	if len(v.Pending) != 1 {
		t.Fatalf("pending = %d", len(v.Pending))
	}
	pend := v.Pending[0]
	if pend.Name != "gate" || pend.ArgsHash == "" {
		t.Fatalf("pending view = %+v", pend)
	}

	// expected_args_hash mismatch → 409.
	resp, b := f.req(http.MethodPost,
		"/v1/approvals/"+pend.CallID+"/decisions",
		map[string]any{"approve": true, "expected_args_hash": "nope"},
		f.auth())
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("hash mismatch: %d %s", resp.StatusCode, b)
	}
	// Correct hash → 200.
	resp, b = f.req(http.MethodPost,
		"/v1/approvals/"+pend.CallID+"/decisions",
		map[string]any{"approve": true, "expected_args_hash": pend.ArgsHash},
		f.auth())
	if resp.StatusCode != 200 {
		t.Fatalf("decide: %d %s", resp.StatusCode, b)
	}
	v = f.waitStatus(ref.RunID, store.RunSucceeded)
	if v.Record.Status != store.RunSucceeded {
		t.Fatalf("status = %s", v.Record.Status)
	}
}

func TestSteerCancelEnqueue(t *testing.T) {
	f := newFixture(t, []fake.Step{
		{Message: textMsg("one")}, {Message: textMsg("two")},
	})
	// Steer a live run: submit then steer quickly — steer may conflict
	// if the run already finished, so use a blocking model instead.
	// Here the fake finishes fast; exercise steer validation via 404
	// and the enqueue/continue path which is deterministic.

	// Enqueue on the task while the first run exists.
	ref := f.submit("first", "")
	resp, b := f.req(http.MethodPost, "/v1/tasks/"+ref.TaskID+"/inputs",
		map[string]any{"input_id": "in1", "input": "second"}, f.auth())
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("enqueue: %d %s", resp.StatusCode, b)
	}
	var enq struct {
		InputID string `json:"input_id"`
		RunID   string `json:"run_id"`
	}
	json.Unmarshal(b, &enq)
	if enq.InputID != "in1" {
		t.Fatalf("enqueue resp = %s", b)
	}
	v := f.waitStatus(ref.RunID, store.RunSucceeded)
	_ = v
	// The queued input claimed into a new run automatically.
	v2 := f.waitStatus2(ref.TaskID)
	if v2 == nil {
		t.Fatal("no follow-up run claimed")
	}
}

// TestContinueTask: enqueue + continue on a task dispatch the queued
// input into a new run.
func TestContinueTask(t *testing.T) {
	gate := tool.Func(tool.Spec{Name: "gate", Version: "1",
		Effect: tool.EffectExec, Description: "t"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("ran", false), nil
		})
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("c1", "gate", json.RawMessage(`{}`))},
		{Message: textMsg("first-run")},
		{Message: textMsg("second-run")},
	}, gate)
	ref := f.submit("go", "")
	v := f.waitStatus(ref.RunID, store.RunWaiting)
	// Deny → run fails (denied call feeds error result, then model step 2
	// finishes it; the task may stay held or active — enqueue+continue
	// works regardless when no active run remains).
	pend := v.Pending[0]
	resp, b := f.req(http.MethodPost,
		"/v1/approvals/"+pend.CallID+"/decisions",
		map[string]any{"approve": false}, f.auth())
	if resp.StatusCode != 200 {
		t.Fatalf("deny: %d %s", resp.StatusCode, b)
	}
	f.waitStatus(ref.RunID, store.RunSucceeded)
	// Enqueue follow-up, then continue.
	resp, b = f.req(http.MethodPost, "/v1/tasks/"+ref.TaskID+"/inputs",
		map[string]any{"input_id": "e1", "input": "again"}, f.auth())
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("enqueue: %d %s", resp.StatusCode, b)
	}
	resp, b = f.req(http.MethodPost, "/v1/tasks/"+ref.TaskID+"/continue",
		nil, f.auth())
	if resp.StatusCode != 200 {
		t.Fatalf("continue: %d %s", resp.StatusCode, b)
	}
	// A second run on the task exists and completes.
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, b = f.req(http.MethodGet, "/v1/runs?limit=10", nil, f.auth())
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("list runs: %d %s", resp.StatusCode, b)
		}
		var list struct {
			Runs []store.RunRecord `json:"runs"`
		}
		json.Unmarshal(b, &list)
		done := false
		for _, r := range list.Runs {
			if r.TaskID == ref.TaskID && r.ID != ref.RunID &&
				r.Status == store.RunSucceeded {
				done = true
			}
		}
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no second run on task: %+v", list.Runs)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitStatus2 waits until the task has a second run and it succeeds.
func (f *fixture) waitStatus2(taskID string) *store.RunRecord {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, b := f.req(http.MethodGet, "/v1/runs?limit=10", nil, f.auth())
		if resp.StatusCode != 200 {
			f.t.Fatalf("list: %d", resp.StatusCode)
		}
		var list struct {
			Runs []store.RunRecord `json:"runs"`
		}
		json.Unmarshal(b, &list)
		for i := range list.Runs {
			if list.Runs[i].TaskID == taskID &&
				list.Runs[i].Status == store.RunSucceeded &&
				list.Runs[i].Result == "two" {
				return &list.Runs[i]
			}
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSteerAndCancelLive(t *testing.T) {
	// A blocking model step lets us steer and cancel deterministically.
	release := make(chan struct{})
	blockModel := &blockOn{fm: fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("late")},
	}}), wait: release}

	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": blockModel},
		Tools:  tool.NewRegistry(), Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ts := httptest.NewServer(server.New(server.Config{
		Engine: e, Token: testToken,
		Agents: map[string]agent.Definition{"coding": {
			Name: "coding", Model: "fake",
			Policy: policy.Config{Mode: policy.ModeSuggest},
		}},
	}))
	defer ts.Close()
	fx := &fixture{t: t, e: e, ts: ts}
	ref := fx.submit("go", "")

	// Steer while the model call blocks → accepted.
	resp, b := fx.req(http.MethodPost, "/v1/runs/"+ref.RunID+"/inputs",
		map[string]any{"input_id": "s1", "input": "steered"}, fx.auth())
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("steer: %d %s", resp.StatusCode, b)
	}
	// Cancel → 202 and the run finalizes cancelled.
	resp, b = fx.req(http.MethodPost, "/v1/runs/"+ref.RunID+"/cancel",
		nil, fx.auth())
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("cancel: %d %s", resp.StatusCode, b)
	}
	close(release)
	v := fx.waitStatus(ref.RunID, store.RunCancelled)
	if v.Record.Status != store.RunCancelled {
		t.Fatalf("status = %s err=%+v", v.Record.Status, v.Record.Error)
	}
}

// blockOn wraps a fake model whose Stream blocks until released.
type blockOn struct {
	fm   *fake.Model
	wait <-chan struct{}
}

func (b *blockOn) Info() model.Info                 { return b.fm.Info() }
func (b *blockOn) Capabilities() model.Capabilities { return b.fm.Capabilities() }
func (b *blockOn) Stream(ctx context.Context, r *model.Request) (model.Stream, error) {
	select {
	case <-b.wait:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return b.fm.Stream(ctx, r)
}

func TestAuthAndOrigin(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("x")}})

	// Missing token → 401.
	resp, _ := f.req(http.MethodGet, "/v1/runs", nil, nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: %d", resp.StatusCode)
	}
	// Wrong token → 401.
	resp, _ = f.req(http.MethodGet, "/v1/runs", nil,
		map[string]string{"Authorization": "Bearer wrong"})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad token: %d", resp.StatusCode)
	}
	// Foreign Origin → 403.
	resp, _ = f.req(http.MethodGet, "/v1/runs", nil, map[string]string{
		"Authorization": "Bearer " + testToken,
		"Origin":        "https://evil.example",
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("foreign origin: %d", resp.StatusCode)
	}
	// Allowed Origin gets CORS headers.
	resp, _ = f.req(http.MethodGet, "/v1/runs", nil, map[string]string{
		"Authorization": "Bearer " + testToken,
		"Origin":        "https://ok.example",
	})
	if resp.StatusCode != 200 ||
		resp.Header.Get("Access-Control-Allow-Origin") != "https://ok.example" {
		t.Fatalf("cors: %d %v", resp.StatusCode, resp.Header)
	}
	// Preflight for the allowed origin.
	r, _ := http.NewRequest(http.MethodOptions, f.ts.URL+"/v1/runs", nil)
	r.Header.Set("Origin", "https://ok.example")
	r.Header.Set("Access-Control-Request-Method", "POST")
	resp2, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("preflight: %d", resp2.StatusCode)
	}
	allowMethods := resp2.Header.Get("Access-Control-Allow-Methods")
	for _, m := range []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		if !strings.Contains(allowMethods, m) {
			t.Fatalf("preflight missing %s in %q", m, allowMethods)
		}
	}
}

func TestBadRequests(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("x")}})

	// Unknown agent → 400.
	resp, b := f.req(http.MethodPost, "/v1/runs",
		map[string]any{"agent": "nope", "input": "x"}, f.auth())
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown agent: %d %s", resp.StatusCode, b)
	}
	// Bad JSON → 400.
	r, _ := http.NewRequest(http.MethodPost, f.ts.URL+"/v1/runs",
		strings.NewReader("{bad"))
	r.Header.Set("Authorization", "Bearer "+testToken)
	resp2, _ := http.DefaultClient.Do(r)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad json: %d", resp2.StatusCode)
	}
	// Unknown run → 404.
	resp, _ = f.req(http.MethodGet, "/v1/runs/nope", nil, f.auth())
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown run: %d", resp.StatusCode)
	}
}

func TestBodyTooLarge(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("x")}})
	f.cfg.MaxBodyBytes = 64
	ts := httptest.NewServer(server.New(f.cfg))
	defer ts.Close()

	big := map[string]any{"agent": "coding", "input": strings.Repeat("x", 1024)}
	body, _ := json.Marshal(big)
	r, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/runs", bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+testToken)
	r.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest &&
		resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize: %d", resp.StatusCode)
	}
}

// TestCrossScopeIsolation (T28): runs are invisible across scopes —
// Watch/Get/Decide/ResolveOperation from another scope all get
// not_found/404, and live events never leak.
func TestCrossScopeIsolation(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{
			"fake": fake.New(fake.Config{Steps: []fake.Step{
				{Message: toolMsg("c1", "gate", json.RawMessage(`{}`))},
				{Message: textMsg("done")},
			}})},
		Tools: tool.NewRegistry(), Workdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	auth := func(r *http.Request) (string, string, error) {
		switch strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ") {
		case "tok-a":
			return "scopeA", "actor-a", nil
		case "tok-b":
			return "scopeB", "actor-b", nil
		}
		return "", "", schema.Errorf(schema.CodeUnauthorized, "bad token")
	}
	ts := httptest.NewServer(server.New(server.Config{
		Engine: e, Authenticate: auth,
		Agents: map[string]agent.Definition{"coding": {
			Name: "coding", Model: "fake",
			Policy: policy.Config{Mode: policy.ModeSuggest},
		}},
	}))
	defer ts.Close()
	fx := &fixture{t: t, e: e, ts: ts}
	authA := map[string]string{"Authorization": "Bearer tok-a"}
	authB := map[string]string{"Authorization": "Bearer tok-b"}

	resp, b := fx.req(http.MethodPost, "/v1/runs",
		map[string]any{"agent": "coding", "input": "go"}, authA)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("submit: %d %s", resp.StatusCode, b)
	}
	var ref runtime.RunRef
	json.Unmarshal(b, &ref)

	// Engine-level cross-scope Watch → not_found.
	ctxB := runtime.WithScope(context.Background(), "scopeB")
	if _, err := e.Watch(ctxB, ref.RunID, 0); schema.CodeOf(err) != schema.CodeNotFound {
		t.Fatalf("engine watch cross-scope: %v", err)
	}
	// HTTP: Get, JSON events, SSE events, decisions, resolutions.
	for _, tc := range []struct {
		method, path string
		headers      map[string]string
	}{
		{http.MethodGet, "/v1/runs/" + ref.RunID, authB},
		{http.MethodGet, "/v1/runs/" + ref.RunID + "/events", authB},
		{http.MethodGet, "/v1/runs/" + ref.RunID + "/history", authB},
		{http.MethodGet, "/v1/runs/" + ref.RunID + "/events",
			map[string]string{"Authorization": "Bearer tok-b",
				"Accept": "text/event-stream"}},
		{http.MethodPost, "/v1/approvals/c1/decisions", authB},
		{http.MethodPost, "/v1/tool-calls/c1/resolutions", authB},
	} {
		var body any
		if tc.method == http.MethodPost {
			body = map[string]any{}
		}
		resp, b := fx.req(tc.method, tc.path, body, tc.headers)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s %s cross-scope: %d %s", tc.method, tc.path,
				resp.StatusCode, b)
		}
	}
	// Scope A still sees its run.
	resp, _ = fx.req(http.MethodGet, "/v1/runs/"+ref.RunID, nil, authA)
	if resp.StatusCode != 200 {
		t.Fatalf("own scope get: %d", resp.StatusCode)
	}
	// the authenticated caller is the run's principal
	if v, err := e.Get(runtime.WithScope(context.Background(), "scopeA"), ref.RunID); err != nil || v.Record.Principal != "actor-a" {
		t.Fatalf("principal: %q %v", v.Record.Principal, err)
	}
}

func TestHealth(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("x")}})
	for _, p := range []string{"/health/live", "/health/ready"} {
		resp, _ := f.req(http.MethodGet, p, nil, nil)
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d", p, resp.StatusCode)
		}
	}
	f.e.Close()
	resp, _ := f.req(http.MethodGet, "/health/ready", nil, nil)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("ready after close: %d", resp.StatusCode)
	}
}

// TestChildEventsOverHTTP: a `task` call's child.started/completed
// events flow through the parent's event stream, and the child run is
// readable over HTTP in the same scope.
func TestChildEventsOverHTTP(t *testing.T) {
	f := newFixture(t, []fake.Step{
		{Message: toolMsg("tc1", "task", json.RawMessage(
			`{"description":"check something out","prompt":"kid job"}`))},
		{Message: textMsg("child report")},
		{Message: textMsg("parent done")},
	})
	def := f.cfg.Agents["coding"]
	def.Tools = append(def.Tools, "task")
	def.Policy.Mode = policy.ModeFullAuto
	f.cfg.Agents["coding"] = def

	ref := f.submit("root", "")
	v := f.waitStatus(ref.RunID, store.RunSucceeded)

	resp, b := f.req(http.MethodGet,
		"/v1/runs/"+ref.RunID+"/events", nil, f.auth())
	if resp.StatusCode != 200 {
		t.Fatalf("events: %d %s", resp.StatusCode, b)
	}
	var env struct {
		Events []schema.Event `json:"events"`
	}
	if err := json.Unmarshal(b, &env); err != nil {
		t.Fatalf("events json: %v", err)
	}
	var childID string
	var sawStarted, sawCompleted bool
	for _, ev := range env.Events {
		switch ev.Type {
		case schema.EventChildStarted:
			var d struct {
				ChildRunID string `json:"child_run_id"`
			}
			if json.Unmarshal(ev.Data, &d) == nil {
				childID = d.ChildRunID
				sawStarted = true
			}
		case schema.EventChildCompleted:
			sawCompleted = true
		}
	}
	if !sawStarted || !sawCompleted || childID == "" {
		t.Fatalf("child events missing over HTTP")
	}
	// The child run itself is readable in the same scope.
	resp, b = f.req(http.MethodGet, "/v1/runs/"+childID, nil, f.auth())
	if resp.StatusCode != 200 {
		t.Fatalf("get child: %d %s", resp.StatusCode, b)
	}
	var cv runtime.RunView
	if err := json.Unmarshal(b, &cv); err != nil {
		t.Fatal(err)
	}
	if cv.Record.ParentRunID != ref.RunID || cv.Record.ParentCallID != "tc1" {
		t.Fatalf("child linkage = %+v", cv.Record)
	}
	// Parent's view lists the child.
	if len(v.Children) != 1 || v.Children[0].RunID != childID {
		t.Fatalf("parent children = %+v", v.Children)
	}
}

// TestResolutionEndpoints (§10): POST resolutions accepts
// risk_acknowledged/request_id, dedups on request_id, and the audit
// history is readable via GET reconciliations.
func TestResolutionEndpoints(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("x")}})
	// Plant a run with an unknown call directly in the store.
	err := f.st.Transact(context.Background(), func(tx store.Tx) error {
		if err := tx.Runs().Create(context.Background(), &store.RunRecord{
			Scope: "local", ID: "run_r1", TaskID: "task_r1",
			Status: store.RunWaiting, WaitReason: store.WaitReconcile,
			Version: 1, CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}); err != nil {
			return err
		}
		return tx.Calls().Insert(context.Background(), &store.CallRecord{
			Scope: "local", RunID: "run_r1", CallID: "call_u1",
			Name: "wt", Input: json.RawMessage(`{}`),
			Status: store.CallUnknown, UpdatedAt: time.Now(),
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	// authorize_retry without risk_acknowledged → 400.
	resp, b := f.req(http.MethodPost, "/v1/tool-calls/call_u1/resolutions",
		map[string]any{"action": "authorize_retry"}, f.auth())
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("no risk: %d %s", resp.StatusCode, b)
	}
	// With risk → 200 + audit record.
	resp, b = f.req(http.MethodPost, "/v1/tool-calls/call_u1/resolutions",
		map[string]any{"action": "authorize_retry",
			"risk_acknowledged": true, "request_id": "req-x"}, f.auth())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("resolve: %d %s", resp.StatusCode, b)
	}
	var rec store.ReconciliationRecord
	json.Unmarshal([]byte(b), &rec)
	if rec.Action != "authorize_retry" || rec.Seq != 1 ||
		rec.Source != "user_asserted" || rec.Actor != "http" {
		t.Fatalf("audit: %s", b)
	}
	// Same request_id dedups (returns original even though call moved on).
	resp, b = f.req(http.MethodPost, "/v1/tool-calls/call_u1/resolutions",
		map[string]any{"action": "abandon", "request_id": "req-x"}, f.auth())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("dedup: %d %s", resp.StatusCode, b)
	}
	json.Unmarshal([]byte(b), &rec)
	if rec.Action != "authorize_retry" {
		t.Fatalf("dedup returned %q", rec.Action)
	}
	// GET reconciliations lists the audit row.
	resp, b = f.req(http.MethodGet, "/v1/tool-calls/call_u1/reconciliations",
		nil, f.auth())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get: %d %s", resp.StatusCode, b)
	}
	var recs []store.ReconciliationRecord
	json.Unmarshal([]byte(b), &recs)
	if len(recs) != 1 || recs[0].Action != "authorize_retry" {
		t.Fatalf("history: %s", b)
	}
	// Unknown call → 404.
	resp, _ = f.req(http.MethodGet, "/v1/tool-calls/nope/reconciliations",
		nil, f.auth())
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown call: %d", resp.StatusCode)
	}
}

// TestMemoryEndpoints: GET /v1/memories lists and DELETE removes
// entries through the engine's configured memory store.
func TestMemoryEndpoints(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{
			"fake": fake.New(fake.Config{Steps: []fake.Step{
				{Message: textMsg("x")}}})},
		Tools:   tool.NewRegistry(),
		Workdir: t.TempDir(),
		Memory:  memory.NewProjectStore(st, "local"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ts := httptest.NewServer(server.New(server.Config{
		Engine: e, Token: testToken}))
	defer ts.Close()
	fx := &fixture{t: t, e: e, ts: ts}

	if _, err := e.Memories(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
	entry, err := memory.NewProjectStore(st, "local").Add(context.Background(),
		memory.Entry{Kind: memory.KindProject, Content: "uses make"})
	if err != nil {
		t.Fatal(err)
	}
	resp, b := fx.req(http.MethodGet, "/v1/memories", nil, fx.auth())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list: %d %s", resp.StatusCode, b)
	}
	var entries []memory.Entry
	json.Unmarshal([]byte(b), &entries)
	if len(entries) != 1 || entries[0].Content != "uses make" {
		t.Fatalf("entries: %s", b)
	}
	resp, _ = fx.req(http.MethodDelete, "/v1/memories/"+entry.ID, nil, fx.auth())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete: %d", resp.StatusCode)
	}
	resp, _ = fx.req(http.MethodDelete, "/v1/memories/"+entry.ID, nil, fx.auth())
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("delete absent: %d", resp.StatusCode)
	}
	resp, b = fx.req(http.MethodPost, "/v1/memories", map[string]string{"kind": "project", "content": "ship on Fridays"}, fx.auth())
	if resp.StatusCode != http.StatusCreated || !strings.Contains(string(b), "ship on Fridays") {
		t.Fatalf("add: %d %s", resp.StatusCode, b)
	}
	resp, _ = fx.req(http.MethodPost, "/v1/memories", map[string]string{"kind": "bogus", "content": "x"}, fx.auth())
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad kind: %d", resp.StatusCode)
	}
	if resp, _ = fx.req(http.MethodPost, "/v1/memories/consolidate", map[string]string{}, fx.auth()); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("consolidate without agent or runs: %d", resp.StatusCode)
	}
	resp, b = fx.req(http.MethodPost, "/v1/memories/consolidate", map[string]string{"agent": "nobody"}, fx.auth())
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(b), `"run_id":""`) {
		t.Fatalf("consolidate with nothing new: %d %s", resp.StatusCode, b)
	}
}

// TestGraphInputOverHTTP: a graph run parks at an interrupt node in
// waiting(input); POST /v1/runs/{id}/graph-input supplies the value
// and the run completes.
func TestGraphInputOverHTTP(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	g := graph.New("gi", "1").State("input", "").State("a", "").
		Interrupt("ask", "a").StartFrom("ask").OutputKey("a").Build()
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools:  tool.NewRegistry(), Workdir: t.TempDir(),
		Retry: model.RetryConfig{MaxAttempts: 1,
			Sleep: func(context.Context, time.Duration) error { return nil }},
		Graphs: map[string]graph.Graph{"gi": g},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ts := httptest.NewServer(server.New(server.Config{
		Engine: e, Token: testToken,
		Agents: map[string]agent.Definition{"gi": {
			Name: "gi", Model: "fake", Graph: "gi",
			Policy: policy.Config{Mode: policy.ModeSuggest},
		}},
	}))
	defer ts.Close()
	fx := &fixture{t: t, e: e, ts: ts}

	resp, b := fx.req(http.MethodPost, "/v1/runs",
		map[string]any{"agent": "gi", "input": "hi"}, fx.auth())
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("submit: %d %s", resp.StatusCode, b)
	}
	var ref runtime.RunRef
	json.Unmarshal(b, &ref)

	// Poll until the interrupt parks the run.
	var run map[string]any
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, b = fx.req(http.MethodGet, "/v1/runs/"+ref.RunID, nil, fx.auth())
		if resp.StatusCode != 200 {
			t.Fatalf("get: %d %s", resp.StatusCode, b)
		}
		var v struct {
			Record struct {
				Status     string `json:"status"`
				WaitReason string `json:"wait_reason"`
			} `json:"record"`
			Graph json.RawMessage `json:"graph"`
		}
		json.Unmarshal(b, &v)
		if v.Record.Status == "waiting" && v.Record.WaitReason == "input" {
			run = map[string]any{"ok": true}
			if len(v.Graph) == 0 {
				t.Fatalf("graph view missing: %s", b)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run never parked: %s", b)
		}
		time.Sleep(20 * time.Millisecond)
	}
	_ = run

	// Provide the input; the run resumes and finishes.
	resp, b = fx.req(http.MethodPost, "/v1/runs/"+ref.RunID+"/graph-input",
		map[string]any{"node": "ask", "value": "hello"}, fx.auth())
	if resp.StatusCode != http.StatusOK &&
		resp.StatusCode != http.StatusAccepted {
		t.Fatalf("graph-input: %d %s", resp.StatusCode, b)
	}
	for {
		resp, b = fx.req(http.MethodGet, "/v1/runs/"+ref.RunID, nil, fx.auth())
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("get run: %d %s", resp.StatusCode, b)
		}
		var v struct {
			Record struct {
				Status string `json:"status"`
				Result string `json:"result"`
			} `json:"record"`
		}
		json.Unmarshal(b, &v)
		if v.Record.Status == "succeeded" {
			if v.Record.Result != "hello" {
				t.Fatalf("result = %q", v.Record.Result)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run never finished: %s", b)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestTriggersOverHTTP: webhook creation returns its token once; hook
// deliveries need that token (user tokens are not accepted); a
// redelivery with the same Idempotency-Key reuses the run; listings never
// expose token hashes.
func TestTriggersOverHTTP(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("triaged")}})
	trig, err := trigger.Open(filepath.Join(t.TempDir(), "triggers.json"), f.e, f.cfg.Agents, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := f.cfg
	cfg.Triggers = trig
	ts := httptest.NewServer(server.New(cfg))
	defer ts.Close()
	f.ts = ts

	resp, b := f.req("POST", "/v1/triggers", map[string]any{"name": "ci", "kind": "webhook",
		"agent": "coding", "prompt": "Triage."}, f.auth())
	if resp.StatusCode != 201 {
		t.Fatalf("create: %d %s", resp.StatusCode, b)
	}
	var created struct {
		Trigger   struct{ ID string } `json:"trigger"`
		HookURL   string              `json:"hook_url"`
		HookToken string              `json:"hook_token"`
	}
	json.Unmarshal(b, &created)
	if created.HookToken == "" || created.HookURL != "/v1/hooks/"+created.Trigger.ID {
		t.Fatalf("created: %s", b)
	}
	payload := map[string]any{"status": "failed"}
	if resp, _ := f.req("POST", created.HookURL, payload, f.auth()); resp.StatusCode != 401 {
		t.Fatalf("user token accepted on hook: %d", resp.StatusCode)
	}
	if resp, _ := f.req("POST", created.HookURL, payload, map[string]string{"X-Threads3-Hook-Token": "bad"}); resp.StatusCode != 401 {
		t.Fatalf("bad hook token: %d", resp.StatusCode)
	}
	h := map[string]string{"X-Threads3-Hook-Token": created.HookToken, "Idempotency-Key": "delivery-1"}
	resp, b1 := f.req("POST", created.HookURL, payload, h)
	_, b2 := f.req("POST", created.HookURL, payload, h)
	if resp.StatusCode != 202 || string(b1) != string(b2) {
		t.Fatalf("hook: %d %s vs %s", resp.StatusCode, b1, b2)
	}
	_, lb := f.req("GET", "/v1/triggers", nil, f.auth())
	if strings.Contains(string(lb), "token_hash") || strings.Contains(string(lb), created.HookToken) {
		t.Fatalf("listing leaks token material: %s", lb)
	}
	if resp, b := f.req("POST", "/v1/triggers", map[string]any{"name": "x", "kind": "schedule",
		"cron": "61 * * * *", "agent": "coding", "prompt": "p"}, f.auth()); resp.StatusCode != 400 {
		t.Fatalf("bad cron: %d %s", resp.StatusCode, b)
	}
}

type staticSource map[string]agent.Definition

func (s staticSource) Agent(scope, name string) (agent.Definition, bool) {
	d, ok := s[name]
	return d, ok
}

func (s staticSource) List(scope string) []server.AgentInfo {
	var out []server.AgentInfo
	for n, d := range s {
		out = append(out, server.AgentInfo{Name: n, Version: 3, Digest: d.Digest()})
	}
	return out
}

// TestAgentSourceAndUsage: an AgentSource replaces the static map for run
// submission and listing; /v1/usage aggregates by agent and model.
func TestAgentSourceAndUsage(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("done")}})
	cfg := f.cfg
	cfg.AgentSource = staticSource{"dyn": {Name: "dyn", Model: "fake", Instructions: "x",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}}
	ts := httptest.NewServer(server.New(cfg))
	defer ts.Close()
	f.ts = ts

	if resp, b := f.req("POST", "/v1/runs", map[string]any{"agent": "coding", "input": "x"}, f.auth()); resp.StatusCode != 400 {
		t.Fatalf("static agent must be shadowed by the source: %d %s", resp.StatusCode, b)
	}
	resp, b := f.req("POST", "/v1/runs", map[string]any{"agent": "dyn", "input": "hi"}, f.auth())
	if resp.StatusCode != 201 {
		t.Fatalf("submit dyn: %d %s", resp.StatusCode, b)
	}
	var ref runtime.RunRef
	json.Unmarshal(b, &ref)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := f.e.WaitTerminal(runtime.WithScope(ctx, "local"), ref.RunID); err != nil {
		t.Fatal(err)
	}
	_, b = f.req("GET", "/v1/agents", nil, f.auth())
	if !strings.Contains(string(b), `"name":"dyn"`) || !strings.Contains(string(b), `"version":3`) {
		t.Fatalf("agents: %s", b)
	}
	_, b = f.req("GET", "/v1/usage", nil, f.auth())
	var u struct {
		Rows []struct {
			Agent, Model string
			Runs         int
			ByStatus     map[string]int `json:"by_status"`
		} `json:"rows"`
		Total struct{ Runs int } `json:"total"`
	}
	json.Unmarshal(b, &u)
	if u.Total.Runs != 1 || len(u.Rows) != 1 || u.Rows[0].Agent != "dyn" || u.Rows[0].ByStatus["succeeded"] != 1 {
		t.Fatalf("usage: %s", b)
	}
	if resp, _ := f.req("GET", "/v1/usage?since=yesterday", nil, f.auth()); resp.StatusCode != 400 {
		t.Fatalf("bad since: %d", resp.StatusCode)
	}
	if resp, _ := f.req("GET", "/v1/usage?bucket=week", nil, f.auth()); resp.StatusCode != 400 {
		t.Fatalf("bad bucket: %d", resp.StatusCode)
	}
	// without bucket the response is unchanged (no series)
	if strings.Contains(string(b), `"series"`) {
		t.Fatalf("series without bucket: %s", b)
	}
	// with a bucket the window is covered by contiguous buckets that sum to the totals
	since := time.Now().UTC().Add(-3 * time.Hour).Format(time.RFC3339)
	_, b = f.req("GET", "/v1/usage?bucket=hour&since="+since, nil, f.auth())
	var h struct {
		Series []struct {
			Start     time.Time
			Runs      int
			Succeeded int
		} `json:"series"`
		Total struct{ Runs int } `json:"total"`
	}
	json.Unmarshal(b, &h)
	runs, ok := 0, true
	for i, p := range h.Series {
		runs += p.Runs
		if i > 0 && p.Start.Sub(h.Series[i-1].Start) != time.Hour {
			ok = false
		}
	}
	if len(h.Series) < 4 || len(h.Series) > 5 || !ok || runs != 1 || h.Total.Runs != 1 || h.Series[len(h.Series)-1].Succeeded+h.Series[len(h.Series)-2].Succeeded != 1 {
		t.Fatalf("hour series: %s", b)
	}
	_, b = f.req("GET", "/v1/usage?bucket=day&since="+time.Now().UTC().Add(-7*24*time.Hour).Format(time.RFC3339), nil, f.auth())
	json.Unmarshal(b, &h)
	if len(h.Series) < 7 || len(h.Series) > 8 {
		t.Fatalf("day series: %d", len(h.Series))
	}
}

// TestExactPublicMountAndWriteError: an Exact public mount answers only
// its own path (never opening other routes), and WriteError renders the
// standard envelope from a mounted handler.
func TestExactPublicMountAndWriteError(t *testing.T) {
	f := newFixture(t, nil)
	cfg := f.cfg
	cfg.Public = []server.Mount{{Prefix: "/", Exact: true,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })}}
	cfg.Mounts = []server.Mount{{Prefix: "/x/", Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		server.WriteError(w, r, schema.Errorf(schema.CodeInvalidInput, "nope"))
	})}}
	ts := httptest.NewServer(server.New(cfg))
	defer ts.Close()
	get := func(path, tok string) (*http.Response, string) {
		r, _ := http.NewRequest("GET", ts.URL+path, nil)
		if tok != "" {
			r.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp, string(b)
	}
	if resp, _ := get("/", ""); resp.StatusCode != 204 {
		t.Fatalf("/: %d", resp.StatusCode)
	}
	if resp, _ := get("/v1/runs", ""); resp.StatusCode != 401 {
		t.Fatalf("/v1/runs: %d", resp.StatusCode)
	}
	resp, body := get("/x/y", testToken)
	if resp.StatusCode != 400 || !strings.Contains(body, `"code":"invalid_input"`) || !strings.Contains(body, `"request_id":"req`) {
		t.Fatalf("mounted error: %d %s", resp.StatusCode, body)
	}
}

// inputSource records AgentWithInputs calls and returns a rendered def.
type inputSource struct {
	staticSource
	got   map[string]string
	badIn bool
}

func (s *inputSource) AgentWithInputs(scope, name string, inputs map[string]string) (agent.Definition, error) {
	if s.badIn {
		return agent.Definition{}, schema.Errorf(schema.CodeInvalidInput, "bad inputs")
	}
	s.got = inputs
	d, ok := s.Agent(scope, name)
	if !ok {
		return agent.Definition{}, schema.Errorf(schema.CodeNotFound, "no agent")
	}
	d.Instructions = "rendered:" + inputs["city"]
	return d, nil
}

func TestRunInputsRoute(t *testing.T) {
	f := newFixture(t, []fake.Step{{Message: textMsg("done")}})
	src := &inputSource{staticSource: staticSource{"dyn": {Name: "dyn", Model: "fake", Instructions: "x",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}}}
	cfg := f.cfg
	cfg.AgentSource = src
	ts := httptest.NewServer(server.New(cfg))
	defer ts.Close()
	f.ts = ts

	// inputs route through AgentWithInputs and land in the run's def
	resp, b := f.req("POST", "/v1/runs", map[string]any{"agent": "dyn", "input": "hi", "inputs": map[string]string{"city": "成都"}}, f.auth())
	if resp.StatusCode != 201 {
		t.Fatalf("inputs submit: %d %s", resp.StatusCode, b)
	}
	if src.got["city"] != "成都" {
		t.Fatalf("inputs not forwarded: %v", src.got)
	}
	var ref runtime.RunRef
	json.Unmarshal(b, &ref)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	v, err := f.e.WaitTerminal(runtime.WithScope(ctx, "local"), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	_ = v

	// inputs when the source lacks the interface → 400
	cfg2 := f.cfg
	cfg2.AgentSource = staticSource{"dyn": {Name: "dyn", Model: "fake", Instructions: "x",
		Policy: policy.Config{Mode: policy.ModeFullAuto}}}
	ts2 := httptest.NewServer(server.New(cfg2))
	defer ts2.Close()
	f.ts = ts2
	resp, b = f.req("POST", "/v1/runs", map[string]any{"agent": "dyn", "input": "hi", "inputs": map[string]string{"city": "x"}}, f.auth())
	if resp.StatusCode != 400 || !strings.Contains(string(b), "not supported") {
		t.Fatalf("non-input source: %d %s", resp.StatusCode, b)
	}

	// validation error from the source → 400 invalid_input
	f.ts = ts
	src.badIn = true
	resp, b = f.req("POST", "/v1/runs", map[string]any{"agent": "dyn", "input": "hi", "inputs": map[string]string{"city": "x"}}, f.auth())
	if resp.StatusCode != 400 || !strings.Contains(string(b), "bad inputs") {
		t.Fatalf("validation: %d %s", resp.StatusCode, b)
	}
}

// Multi-user hosts: a caller's kind=user memories are its own; other
// principals neither list nor delete them.
func TestUserMemoryPerPrincipal(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{})}, Tools: tool.NewRegistry(), Workdir: t.TempDir(),
		Memory: memory.NewProjectStore(st, "")})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	auth := func(r *http.Request) (string, string, error) {
		return "local", strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), nil
	}
	ts := httptest.NewServer(server.New(server.Config{Engine: e, Authenticate: auth}))
	defer ts.Close()
	fx := &fixture{t: t, e: e, ts: ts}
	a, b := map[string]string{"Authorization": "Bearer user:a"}, map[string]string{"Authorization": "Bearer user:b"}
	resp, body := fx.req(http.MethodPost, "/v1/memories", map[string]string{"kind": "user", "content": "A likes tea"}, a)
	var en memory.Entry
	if json.Unmarshal(body, &en); resp.StatusCode != http.StatusCreated || en.Kind != memory.PrincipalKind("user:a") {
		t.Fatalf("add: %d %s", resp.StatusCode, body)
	}
	if resp, body := fx.req(http.MethodPost, "/v1/memories", map[string]string{"kind": en.Kind, "content": "forged"}, b); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("foreign kind add: %d %s", resp.StatusCode, body)
	}
	if _, body := fx.req(http.MethodGet, "/v1/memories", nil, b); strings.Contains(string(body), "A likes tea") {
		t.Fatalf("b lists a's memory: %s", body)
	}
	if resp, _ := fx.req(http.MethodDelete, "/v1/memories/"+en.ID, nil, b); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("b deletes a's memory: %d", resp.StatusCode)
	}
	if _, body := fx.req(http.MethodGet, "/v1/memories?kind=user", nil, a); !strings.Contains(string(body), "A likes tea") {
		t.Fatalf("a's own: %s", body)
	}
}
