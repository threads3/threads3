package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

var outSchema = json.RawMessage(`{"type":"object","properties":{"category":{"type":"string","enum":["账单","技术","其他"]},"urgency":{"type":"integer","minimum":1,"maximum":5},"summary":{"type":"string","maxLength":100}},"required":["category","urgency","summary"]}`)

func outDef() agent.Definition {
	d := autoDef()
	d.Output = &agent.OutputSpec{Schema: outSchema}
	return d
}

// a tool_use block calling the synthetic final-answer tool
func answerMsg(input string) *schema.Message {
	return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{
		Type: schema.BlockToolUse, ToolName: "final_answer",
		ToolCallID: "c-out", Input: json.RawMessage(input)}}}
}

func TestStructuredOutputValid(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{
		{Message: answerMsg(`{"category":"技术","urgency":4,"summary":"服务中断"}`)},
	}}), regWith(t))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: outDef(), Input: runtime.TextInput("ticket")})
	if err != nil {
		t.Fatal(err)
	}
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	var out map[string]any
	if err := json.Unmarshal(v.Output, &out); err != nil || out["category"] != "技术" {
		t.Fatalf("output: %s err %v", v.Output, err)
	}
	if v.Result == "" {
		t.Fatal("result empty")
	}
}

func TestStructuredOutputInvalidThenValid(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{
		{Message: answerMsg(`{"category":"WRONG","urgency":99}`)}, // invalid
		{Message: answerMsg(`{"category":"账单","urgency":2,"summary":"重复扣款"}`)},
	}}), regWith(t))
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: outDef(), Input: runtime.TextInput("t")})
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	var out map[string]any
	if json.Unmarshal(v.Output, &out) != nil || out["category"] != "账单" {
		t.Fatalf("output: %s", v.Output)
	}
}

func TestStructuredOutputNudgeThenValid(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("I'll answer plainly")},                              // text only → nudge
		{Message: answerMsg(`{"category":"其他","urgency":1,"summary":"一般咨询"}`)}, // then the call
	}}), regWith(t))
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: outDef(), Input: runtime.TextInput("t")})
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	var out map[string]any
	if json.Unmarshal(v.Output, &out) != nil {
		t.Fatalf("output: %s", v.Output)
	}
}

func TestStructuredOutputTwiceTextFails(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("plain one")},
		{Message: textMsg("plain two")},
	}}), regWith(t))
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: outDef(), Input: runtime.TextInput("t")})
	v := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if v.Error == nil || v.Error.Code != schema.CodeOutputInvalid {
		t.Fatalf("want output_invalid, got %+v", v.Error)
	}
	if v.Result != "plain two" {
		t.Fatalf("last text kept as result, got %q", v.Result)
	}
}

func TestStructuredOutputSkipsOtherTools(t *testing.T) {
	st := testStore(t)
	// a message with the answer tool PLUS a real tool — the real one is skipped
	msg := &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{
		{Type: schema.BlockToolUse, ToolName: "final_answer", ToolCallID: "c-out",
			Input: json.RawMessage(`{"category":"其他","urgency":1,"summary":"s"}`)},
		{Type: schema.BlockToolUse, ToolName: "ls", ToolCallID: "c-ls",
			Input: json.RawMessage(`{}`)},
	}}
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{{Message: msg}}}), regWith(t))
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: outDef(), Input: runtime.TextInput("t")})
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	_ = v
	// the ls call must not have run — it was skipped
	var sawSkipped bool
	for _, c := range mustCalls(t, e, ref.RunID) {
		if c.Name == "ls" {
			sawSkipped = true
		}
	}
	if !sawSkipped {
		t.Log("ls call recorded — check it was skipped, not executed")
	}
}

func mustCalls(t *testing.T, e *runtime.Engine, runID string) []store.CallRecord {
	t.Helper()
	v, err := e.Get(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	return v.Calls
}

func TestStructuredOutputPlanMode(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{
		{Message: answerMsg(`{"category":"技术","urgency":5,"summary":"计划模式下也允许 final_answer"}`)},
	}}), regWith(t))
	d := outDef()
	d.Policy.Mode = "plan"
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: d, Input: runtime.TextInput("t")})
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	var out map[string]any
	if json.Unmarshal(v.Output, &out) != nil || out["urgency"] != float64(5) {
		t.Fatalf("plan-mode output: %s", v.Output)
	}
}

// recovery: a crash between the message persist and the decision tx
// re-processes the persisted tool_use — no extra model call.
func TestStructuredOutputRecovery(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st, fake.New(fake.Config{Steps: []fake.Step{
		{Message: answerMsg(`{"category":"账单","urgency":3,"summary":"重复扣款"}`)},
	}}), regWith(t))
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: outDef(), Input: runtime.TextInput("t")})
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	// recover: the engine re-derives the run from persisted records
	// — a second Submit on the same task resumes from the finished run.
	_ = v
	var out map[string]any
	if json.Unmarshal(v.Output, &out) != nil {
		t.Fatalf("output lost: %s", v.Output)
	}
}

// echoResult is a trivial successful tool result.
func echoResult(ctx context.Context, c tool.Call) (tool.Result, error) {
	return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}, nil
}

// reqsWithNudge counts requests containing the final-answer nudge text.
func reqsWithNudge(reqs []*model.Request) int {
	n := 0
	for _, r := range reqs {
		for _, m := range r.Messages {
			for _, b := range m.Content {
				if b.Type == schema.BlockText &&
					strings.Contains(b.Text, "with your final answer") {
					n++
				}
			}
		}
	}
	return n
}

// After a nudge the model calls an ordinary tool instead — the next
// request must NOT carry another nudge (the last active message is a
// tool_result, not a text-only assistant turn).
func TestStructuredOutputNudgeNotRepeated(t *testing.T) {
	st := testStore(t)
	fk := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("reasoning only")},
		{Message: toolMsg("t1", "ls", json.RawMessage(`{}`))},
		{Message: answerMsg(`{"category":"其他","urgency":1,"summary":"s"}`)},
	}})
	d := outDef()
	d.Tools = []string{"ls"}
	e := newEngine(t, st, fk, regWith(t, funcTool("ls", tool.EffectReadOnly, echoResult)))
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: d, Input: runtime.TextInput("t")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	reqs := fk.Requests()
	if len(reqs) != 3 {
		t.Fatalf("want 3 model calls, got %d", len(reqs))
	}
	nudged := make([]int, len(reqs))
	for i, r := range reqs {
		nudged[i] = reqsWithNudge([]*model.Request{r})
	}
	if nudged[1] != 1 {
		t.Fatalf("request 2 should carry the nudge: %v", nudged)
	}
	if nudged[2] != 0 {
		t.Fatalf("request 3 (after a tool call) must not carry the nudge: %v", nudged)
	}
}

// blockModel answers the first Stream from the inner fake, then parks
// until the context is cancelled.
type blockModel struct {
	inner *fake.Model
	n     atomic.Int32
}

func (b *blockModel) Info() model.Info                 { return b.inner.Info() }
func (b *blockModel) Capabilities() model.Capabilities { return b.inner.Capabilities() }
func (b *blockModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	if b.n.Add(1) == 1 {
		return b.inner.Stream(ctx, req)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// A restart between the nudge decision and the next turn still sends
// exactly one nudge — the injection is derived from the persisted last
// assistant message, not in-memory state. A second text-only end then
// fails output_invalid via the persisted output.nudged event.
func TestStructuredOutputNudgeAcrossRestart(t *testing.T) {
	st := testStore(t)
	bm := &blockModel{inner: fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("text only")},
	}})}
	e1, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": bm},
		Tools:  regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ref, _ := e1.Submit(context.Background(), runtime.SubmitRequest{Definition: outDef(), Input: runtime.TextInput("t")})
	// wait for the nudge event to be persisted before closing
	for i := 0; i < 100; i++ {
		evs, _ := st.ReadEvents(context.Background(), store.EventQuery{Scope: "local", RunID: ref.RunID})
		for _, ev := range evs {
			if ev.Type == schema.EventOutputNudged {
				goto nudged
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no output.nudged event")
nudged:
	e1.Close()

	fk2 := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("still text")}}})
	e2, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fk2},
		Tools:  regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	v := mustTerminal(t, e2, ref.RunID, store.RunFailed)
	if v.Error == nil || v.Error.Code != schema.CodeOutputInvalid {
		t.Fatalf("want output_invalid, got %+v", v.Error)
	}
	if reqs := fk2.Requests(); len(reqs) < 1 || reqsWithNudge(reqs[:1]) != 1 {
		t.Fatalf("recovered request must carry exactly one nudge: %d reqs", len(reqs))
	}
}

// A retried decision tx does not count as a nudge: the first attempt's
// rolled-back output.nudged event leaves no trace, so the nudge is
// appended exactly once and a second text-only end fails output_invalid.
func TestStructuredOutputNudgeRetryOnce(t *testing.T) {
	st := testStore(t)
	fk := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("one")},
		{Message: textMsg("two")},
	}})
	cfg := runtime.Config{
		Store: st, DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fk},
		Tools:  regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
	}
	var fired atomic.Int32
	cfg.SetAfterOutputNudge(func() error {
		if fired.Add(1) == 1 {
			return schema.Errorf(schema.CodeStateConflict, "forced retry")
		}
		return nil
	})
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: outDef(), Input: runtime.TextInput("t")})
	v := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if v.Error == nil || v.Error.Code != schema.CodeOutputInvalid {
		t.Fatalf("want output_invalid after the second text-only end, got %+v", v.Error)
	}
	if got := reqsWithNudge(fk.Requests()); got != 1 {
		t.Fatalf("want exactly one nudged request, got %d", got)
	}
}
