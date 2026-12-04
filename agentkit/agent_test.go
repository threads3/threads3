package agentkit_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/prebuilt"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

var ctx = context.Background()

func text(s string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func calls(cs ...[3]string) fake.Step {
	m := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse}
	for _, c := range cs {
		m.Content = append(m.Content, schema.Block{Type: schema.BlockToolUse, ToolCallID: c[0], ToolName: c[1], Input: json.RawMessage(c[2])})
	}
	return fake.Step{Message: m}
}

type cityIn struct {
	City string `json:"city" desc:"city name"`
}

func weatherTool(runs *atomic.Int32) tool.Tool {
	return tool.Typed(tool.Spec{Name: "weather", Version: "1", Description: "weather by city", Effect: tool.EffectReadOnly},
		func(_ context.Context, _ tool.Call, in cityIn) (tool.Result, error) {
			runs.Add(1)
			return tool.TextResult("sunny in "+in.City, false), nil
		})
}

func TestRunTextAndToolLoop(t *testing.T) {
	var runs atomic.Int32
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"c1", "weather", `{"city":"Oslo"}`}, [3]string{"c2", "weather", `{"city":"Rome"}`}),
		text("Oslo and Rome are sunny."),
	}})
	a, err := agentkit.New(m, agentkit.WithSystemPrompt("be brief"), agentkit.WithTools(weatherTool(&runs)))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agentkit.Prompt("weather?"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "Oslo and Rome are sunny." || runs.Load() != 2 {
		t.Fatalf("text=%q runs=%d", res.Text(), runs.Load())
	}
	// user, assistant(2 calls), one merged tool-result message, assistant
	if len(res.Messages) != 4 || len(res.Messages[2].Content) != 2 || res.Messages[2].Content[0].ToolCallID != "c1" {
		t.Fatalf("messages = %+v", res.Messages)
	}
	reqs := m.Requests()
	if reqs[0].System != "be brief" || len(reqs[0].Tools) != 1 || len(reqs[1].Messages) != 3 {
		t.Fatalf("requests: %+v", reqs[1].Messages)
	}
}

// The request shares the state's message list: a wrapper appending to it
// (request-only notes) must leave the thread unchanged, also when the list
// has room to grow in place.
func TestRequestAppendsStayOutOfTheThread(t *testing.T) {
	var runs atomic.Int32
	steps := []fake.Step{}
	for i := range 6 {
		steps = append(steps, calls([3]string{fmt.Sprint("c", i), "weather", `{"city":"Oslo"}`}))
	}
	m := fake.New(fake.Config{Steps: append(steps, text("done"))})
	note := agentkit.WrapModelCall("note", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		cp := *r
		cp.Messages = append(cp.Messages, agentkit.UserText("request-only note"))
		return next(ctx, &cp)
	})
	a, err := agentkit.New(m, agentkit.WithTools(weatherTool(&runs)), agentkit.WithMiddleware(note))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agentkit.Prompt("weather?"))
	if err != nil {
		t.Fatal(err)
	}
	for i, msg := range res.Messages {
		if strings.Contains(schema.Text(msg.Content), "request-only note") {
			t.Fatalf("message %d of the thread is a request note: %+v", i, msg)
		}
	}
	for i, r := range m.Requests() {
		if n := len(r.Messages); schema.Text(r.Messages[n-1].Content) != "request-only note" || n != 2*i+2 {
			t.Fatalf("request %d: %d messages, last %+v", i, n, r.Messages[n-1])
		}
	}
}

func TestHumanInTheLoopRunsEachCallOnce(t *testing.T) {
	var weatherRuns, sendRuns atomic.Int32
	send := tool.Func(tool.Spec{Name: "send_email", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			sendRuns.Add(1)
			return tool.TextResult("sent "+string(c.Input), false), nil
		})
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"c1", "weather", `{"city":"Oslo"}`}, [3]string{"c2", "send_email", `{"to":"a"}`}, [3]string{"c3", "send_email", `{"to":"b"}`}),
		text("done"),
	}})
	a, err := agentkit.New(m, agentkit.WithTools(weatherTool(&weatherRuns), send),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_*": {Description: "mail"}})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t1", agentkit.Prompt("go"))
	if err != nil || !res.Interrupted() || len(res.Interrupts) != 2 {
		t.Fatalf("%+v %v", res.Interrupts, err)
	}
	reqs := agentkit.Requests(res)
	if len(reqs) != 2 || weatherRuns.Load() != 1 || sendRuns.Load() != 0 {
		t.Fatalf("reqs=%v weather=%d send=%d", reqs, weatherRuns.Load(), sendRuns.Load())
	}
	res, err = a.Invoke(ctx, "t1", agentkit.Decide(res, func(r agentkit.ApprovalRequest) agentkit.Decision {
		if strings.Contains(string(r.Args), `"a"`) {
			return agentkit.Decision{Type: agentkit.Edit, Args: json.RawMessage(`{"to":"a2"}`)}
		}
		return agentkit.Decision{Type: agentkit.Reject, Message: "not b"}
	}))
	if err != nil || res.Interrupted() || res.Text() != "done" {
		t.Fatalf("%+v %v", res, err)
	}
	if weatherRuns.Load() != 1 || sendRuns.Load() != 1 {
		t.Fatalf("weather=%d send=%d (calls must run once)", weatherRuns.Load(), sendRuns.Load())
	}
	results := res.Messages[2].Content
	if len(results) != 3 || !strings.Contains(agentkit.TextOf(schema.Message{Content: results[1].Content}), "a2") || !results[2].IsError {
		t.Fatalf("results = %+v", results)
	}
}

func TestInterruptedSideEffectIsReconciledNotRerun(t *testing.T) {
	var charges atomic.Int32
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	crash := atomic.Bool{}
	crash.Store(true)
	charge := tool.Func(tool.Spec{Name: "charge", Version: "1", Effect: tool.EffectExternalWrite, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			charges.Add(1)
			if crash.Load() { // the process "dies" mid-call
				cancel()
				<-ctx.Done()
				return tool.Result{}, ctx.Err()
			}
			return tool.TextResult("charged", false), nil
		})
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "charge", `{"usd":5}`}), text("billing done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(charge))
	a.Invoke(cctx, "t", agentkit.Prompt("bill me"))
	crash.Store(false)

	res, err := a.Invoke(ctx, "t", agentkit.Continue())
	reqs := agentkit.Requests(res)
	if err != nil || len(reqs) != 1 || charges.Load() != 1 {
		t.Fatalf("%v %v charges=%d", reqs, err, charges.Load())
	}
	for _, r := range reqs {
		if r.Kind != agentkit.KindOutcomeUnknown || r.Tool != "charge" {
			t.Fatalf("request = %+v", r)
		}
	}
	// ApproveAll does not answer an unknown outcome.
	if res, _ = a.Invoke(ctx, "t", agentkit.ApproveAll(res)); !res.Interrupted() || charges.Load() != 1 {
		t.Fatalf("ApproveAll resolved it: charges=%d", charges.Load())
	}
	res, err = a.Invoke(ctx, "t", agentkit.Decide(res, func(agentkit.ApprovalRequest) agentkit.Decision {
		return agentkit.Decision{Type: agentkit.Applied, Message: "visible in Stripe"}
	}))
	if err != nil || res.Text() != "billing done" || charges.Load() != 1 {
		t.Fatalf("%q %v charges=%d", res.Text(), err, charges.Load())
	}
	if got := agentkit.TextOf(schema.Message{Content: res.Messages[2].Content[0].Content}); !strings.Contains(got, "visible in Stripe") {
		t.Fatalf("tool result = %q", got)
	}
}

type answer struct {
	City string  `json:"city"`
	Temp float64 `json:"temp"`
}

func TestStructuredOutput(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"r", "respond", `{"city":"Oslo","temp":3.5}`})}})
	a, err := agentkit.New(m, agentkit.WithOutput[answer]())
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agentkit.Prompt("?"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := agentkit.Output[answer](res)
	if err != nil || got != (answer{"Oslo", 3.5}) {
		t.Fatalf("%+v %v", got, err)
	}
	if len(m.Requests()) != 1 {
		t.Fatalf("model called %d times after the answer", len(m.Requests()))
	}
}

func TestStructuredOutputStrategies(t *testing.T) {
	run := func(t *testing.T, m *fake.Model) (*agentkit.Result, answer, error) {
		t.Helper()
		a, err := agentkit.New(m, agentkit.WithOutput[answer]())
		if err != nil {
			t.Fatal(err)
		}
		res, err := a.Invoke(ctx, "", agentkit.Prompt("?"))
		if err != nil {
			t.Fatal(err)
		}
		got, err := agentkit.Output[answer](res)
		return res, got, err
	}
	t.Run("text JSON answer", func(t *testing.T) {
		m := fake.New(fake.Config{Steps: []fake.Step{text("```json\n{\"city\":\"Oslo\",\"temp\":3}\n```")}})
		if _, got, err := run(t, m); err != nil || got != (answer{"Oslo", 3}) || len(m.Requests()) != 1 {
			t.Fatalf("%+v %v calls %d", got, err, len(m.Requests()))
		}
	})
	t.Run("reminder once then the tool", func(t *testing.T) {
		m := fake.New(fake.Config{Steps: []fake.Step{text("It is cold in Oslo."), calls([3]string{"r", "respond", `{"city":"Oslo","temp":1}`})}})
		res, got, err := run(t, m)
		if err != nil || got != (answer{"Oslo", 1}) {
			t.Fatalf("%+v %v", got, err)
		}
		second := m.Requests()[1].Messages
		if last := second[len(second)-1]; last.Role != schema.RoleUser || !strings.Contains(schema.Text(last.Content), "respond") {
			t.Fatalf("second request ends with %+v", last)
		}
		for _, msg := range res.Messages {
			if strings.Contains(schema.Text(msg.Content), "did not give the structured answer") {
				t.Fatal("the reminder was stored")
			}
		}
	})
	t.Run("reminder only once per run", func(t *testing.T) {
		m := fake.New(fake.Config{Steps: []fake.Step{text("one"), text("two")}})
		if _, _, err := run(t, m); !errors.Is(err, agentkit.ErrNoOutput) || len(m.Requests()) != 2 {
			t.Fatalf("%v calls %d", err, len(m.Requests()))
		}
	})
	t.Run("invalid input is sent back", func(t *testing.T) {
		m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"r1", "respond", `{"city":"Oslo"}`}), calls([3]string{"r2", "respond", `{"city":"Oslo","temp":2}`})}})
		if _, got, err := run(t, m); err != nil || got.Temp != 2 {
			t.Fatalf("%+v %v", got, err)
		}
	})
	t.Run("several respond calls are refused", func(t *testing.T) {
		m := fake.New(fake.Config{Steps: []fake.Step{
			calls([3]string{"r1", "respond", `{"city":"A","temp":1}`}, [3]string{"r2", "respond", `{"city":"B","temp":2}`}),
			calls([3]string{"r3", "respond", `{"city":"B","temp":2}`})}})
		if _, got, err := run(t, m); err != nil || got.City != "B" || len(m.Requests()) != 2 {
			t.Fatalf("%+v %v calls %d", got, err, len(m.Requests()))
		}
	})
	t.Run("provider strategy", func(t *testing.T) {
		m := fake.New(fake.Config{Capabilities: model.Capabilities{Tools: true, StructuredOutput: true},
			Steps: []fake.Step{text(`{"city":"Rome","temp":20}`)}})
		_, got, err := run(t, m)
		req := m.Requests()[0]
		if err != nil || got.City != "Rome" || req.ResponseFormat == nil || req.ResponseFormat.Name != "respond" || len(req.Tools) != 0 {
			t.Fatalf("%+v %v format %+v tools %d", got, err, req.ResponseFormat, len(req.Tools))
		}
		if strings.Contains(req.System, "`respond` tool") {
			t.Fatalf("system prompt names the tool: %q", req.System)
		}
	})
	t.Run("fallback model gets the tool back", func(t *testing.T) {
		plain := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"r", "respond", `{"city":"Rome","temp":20}`})}})
		m := fake.New(fake.Config{Capabilities: model.Capabilities{StructuredOutput: true}})
		swap := agentkit.WrapModelCall("swap", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
			cp := *r
			cp.Model = plain
			return next(ctx, &cp)
		})
		a, _ := agentkit.New(m, agentkit.WithOutput[answer](), agentkit.WithMiddleware(swap))
		res, err := a.Invoke(ctx, "", agentkit.Prompt("?"))
		if err != nil {
			t.Fatal(err)
		}
		req := plain.Requests()[0]
		if got, err := agentkit.Output[answer](res); err != nil || got.City != "Rome" || req.ResponseFormat != nil || len(req.Tools) != 1 {
			t.Fatalf("%+v %v format %+v tools %d", got, err, req.ResponseFormat, len(req.Tools))
		}
	})
}

func TestMiddlewareOrderJumpAndLimit(t *testing.T) {
	var mu sync.Mutex
	var order []string
	rec := func(s string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, s)
	}
	hook := func(name string) []agentkit.Middleware {
		return []agentkit.Middleware{
			agentkit.BeforeModel(name+"_bm", func(context.Context, *agentkit.Context) error { rec(name + ".before"); return nil }),
			agentkit.AfterModel(name+"_am", func(context.Context, *agentkit.Context) error { rec(name + ".after"); return nil }),
		}
	}
	m := fake.New(fake.Config{Steps: []fake.Step{text("one"), text("two")}})
	mws := append(hook("a"), hook("b")...)
	mws = append(mws, agentkit.AfterAgent("done", func(_ context.Context, c *agentkit.Context) error { rec("after_agent"); return nil }))
	a, err := agentkit.New(m, agentkit.WithMiddleware(mws...))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "", agentkit.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	want := []string{"a.before", "b.before", "b.after", "a.after", "after_agent"}
	if !slices.Equal(order, want) {
		t.Fatalf("order = %v", order)
	}

	// ModelCallLimit: the second input on the thread is stopped before the model.
	lm := fake.New(fake.Config{Steps: []fake.Step{text("first")}})
	la, _ := agentkit.New(lm, agentkit.WithMiddleware(prebuilt.ModelCallLimit(prebuilt.ModelCallLimitConfig{Thread: 1})))
	la.Invoke(ctx, "t", agentkit.Prompt("1"))
	res, err := la.Invoke(ctx, "t", agentkit.Prompt("2"))
	if err != nil || !strings.Contains(res.Text(), "limit (1)") || len(lm.Requests()) != 1 {
		t.Fatalf("limit: %q %v", res.Text(), err)
	}

	if _, err := agentkit.New(lm, agentkit.WithMiddleware(namedOnly("x"))); err == nil {
		t.Fatal("a middleware without hooks was accepted")
	}
}

type namedOnly string

func (n namedOnly) Name() string { return string(n) }

func TestFallbackAndStream(t *testing.T) {
	bad := fake.New(fake.Config{Steps: []fake.Step{{Err: errors.New("provider down")}}})
	good := fake.New(fake.Config{Steps: []fake.Step{text("from fallback")}})
	a, err := agentkit.New(bad, agentkit.WithMiddleware(agentkit.ModelFallback(good)))
	if err != nil {
		t.Fatal(err)
	}
	var deltas strings.Builder
	var kinds []agentkit.EventKind
	for ev, err := range a.Stream(ctx, "s", agentkit.Prompt("hi")) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == agentkit.EventText {
			deltas.WriteString(ev.Text)
		}
		if len(kinds) == 0 || kinds[len(kinds)-1] != ev.Kind {
			kinds = append(kinds, ev.Kind)
		}
	}
	if deltas.String() != "from fallback" || !slices.Contains(kinds, agentkit.EventMessage) {
		t.Fatalf("deltas=%q kinds=%v", deltas.String(), kinds)
	}
	snap, err := a.State(ctx, "s")
	if err != nil || len(snap.Next) != 0 {
		t.Fatalf("state: %+v %v", snap, err)
	}
}

func TestDanglingCallsClosedOnNewInput(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "send", `{}`}), text("ok")}})
	send := tool.Func(tool.Spec{Name: "send", Version: "1", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("sent", false), nil })
	a, _ := agentkit.New(m, agentkit.WithTools(send), agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"*": {}})))
	if res, _ := a.Invoke(ctx, "t", agentkit.Prompt("send it")); !res.Interrupted() {
		t.Fatal("expected a pause")
	}
	// The user moves on instead of deciding: the request closes the call.
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("never mind"))
	if err != nil || res.Text() != "ok" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	last := m.Requests()[1].Messages
	if len(last) != 4 || !last[2].Content[0].IsError {
		t.Fatalf("request history: %s", fmt.Sprint(last))
	}
}

func TestResultUsage(t *testing.T) {
	withUsage := func(s string, in, out int64) fake.Step {
		st := text(s)
		st.Message.Usage = &schema.Usage{InputTokens: in, OutputTokens: out, Known: true}
		return st
	}
	m := fake.New(fake.Config{Steps: []fake.Step{withUsage("a", 10, 2), withUsage("b", 30, 5), text("c")}})
	a, _ := agentkit.New(m)
	a.Invoke(ctx, "t", agentkit.Prompt("1"))
	res, _ := a.Invoke(ctx, "t", agentkit.Prompt("2"))
	if u := res.Usage(); !u.Known || u.InputTokens != 40 || u.OutputTokens != 7 {
		t.Fatalf("usage = %+v", u)
	}
	res, _ = a.Invoke(ctx, "t", agentkit.Prompt("3")) // a reply without usage
	if res.Usage().Known {
		t.Fatal("unknown usage reported as known")
	}
}

func TestHumanInTheLoopWhen(t *testing.T) {
	var ran []string
	del := tool.Func(tool.Spec{Name: "rm", Version: "1", Effect: tool.EffectWorkspaceWrite, Description: "rm", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			ran = append(ran, string(c.Input))
			return tool.TextResult("ok", false), nil
		})
	hitl := agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"rm": {When: func(c *agentkit.ToolCall) bool {
		return !strings.Contains(string(c.Input), "/tmp/")
	}}})
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"a", "rm", `{"p":"/tmp/x"}`}, [3]string{"b", "rm", `{"p":"/prod"}`}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(del), agentkit.WithMiddleware(hitl))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil || len(res.Interrupts) != 1 || len(ran) != 1 {
		t.Fatalf("%v interrupts=%d ran=%v", err, len(res.Interrupts), ran)
	}
}

// Respond answers in the tool's place (ask-user style): the tool does not
// run and the message is its result; it must be allowed explicitly.
func TestHumanInTheLoopRespond(t *testing.T) {
	ran := 0
	ask := tool.Func(tool.Spec{Name: "ask_user", Version: "1", Effect: tool.EffectReadOnly, Description: "ask", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			ran++
			return tool.TextResult("tool ran", false), nil
		})
	run := func(allowed []agentkit.DecisionType) (string, bool) {
		m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"q", "ask_user", `{"question":"colour?"}`}), text("thanks")}})
		a, _ := agentkit.New(m, agentkit.WithTools(ask), agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"ask_user": {Allowed: allowed}})))
		res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
		if err != nil || len(res.Interrupts) != 1 {
			t.Fatalf("%v %d", err, len(res.Interrupts))
		}
		if _, err := a.Invoke(ctx, "t", agentkit.Decide(res, func(agentkit.ApprovalRequest) agentkit.Decision {
			return agentkit.Decision{Type: agentkit.Respond, Message: "blue"}
		})); err != nil {
			t.Fatal(err)
		}
		last := m.Requests()[1].Messages
		tr := last[len(last)-1].Content[0]
		return schema.Text(tr.Content), tr.IsError
	}
	if got, isErr := run([]agentkit.DecisionType{agentkit.Respond}); got != "blue" || isErr || ran != 0 {
		t.Fatalf("respond: %q err=%v ran=%d", got, isErr, ran)
	}
	if got, isErr := run(nil); !isErr || !strings.Contains(got, "not allowed") || ran != 0 {
		t.Fatalf("respond without opting in: %q", got)
	}
}

// A provider reusing a message id across replies: every reply stays its
// own message (Messages replaces by id, so a reused id would overwrite the
// earlier reply and orphan its tool results).
func TestRepeatedReplyIDsKeepEveryReply(t *testing.T) {
	var runs atomic.Int32
	withID := func(st fake.Step) fake.Step { st.Message.ID = "same-id"; return st }
	m := fake.New(fake.Config{Steps: []fake.Step{
		withID(calls([3]string{"a", "weather", `{"city":"Oslo"}`})),
		withID(calls([3]string{"b", "weather", `{"city":"Rome"}`})),
		withID(text("done")),
	}})
	a, err := agentkit.New(m, agentkit.WithTools(weatherTool(&runs)))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil || res.Text() != "done" || runs.Load() != 2 {
		t.Fatalf("%v %q runs=%d", err, res.Text(), runs.Load())
	}
	ids := map[string]bool{}
	var assistants int
	for _, msg := range res.Messages {
		if msg.Role == schema.RoleAssistant {
			assistants++
			ids[msg.ID] = true
		}
	}
	if assistants != 3 || len(ids) != 3 {
		t.Fatalf("assistant replies = %d, distinct ids = %d", assistants, len(ids))
	}
}

// midStream streams one text delta, then fails.
type midStream struct{ sent bool }

func (s *midStream) Recv() (model.StreamEvent, error) {
	if !s.sent {
		s.sent = true
		return model.StreamEvent{Type: model.EventTextDelta, Delta: "partial"}, nil
	}
	return model.StreamEvent{}, errors.New("connection reset")
}
func (s *midStream) Close() error { return nil }

type midFail struct{ calls atomic.Int32 }

func (m *midFail) Info() model.Info                 { return model.Info{Provider: "x", Model: "mid"} }
func (m *midFail) Capabilities() model.Capabilities { return model.Capabilities{} }
func (m *midFail) Stream(context.Context, *model.Request) (model.Stream, error) {
	m.calls.Add(1)
	return &midStream{}, nil
}

// Output already reached the consumer: neither a fallback nor a retry may
// send it a second answer.
func TestNoFallbackOrRetryAfterStreamedOutput(t *testing.T) {
	for name, mw := range map[string]func(model.Model) agentkit.Middleware{
		"fallback": func(m model.Model) agentkit.Middleware { return agentkit.ModelFallback(m) },
		"retry":    func(model.Model) agentkit.Middleware { return agentkit.ModelRetry(3, time.Millisecond) },
	} {
		t.Run(name, func(t *testing.T) {
			primary := &midFail{}
			backup := fake.New(fake.Config{Steps: []fake.Step{text("second answer")}})
			a, _ := agentkit.New(primary, agentkit.WithMiddleware(mw(backup)))
			if _, err := a.Run(ctx, "q"); err == nil {
				t.Fatal("the mid-stream failure was hidden")
			}
			if primary.calls.Load() != 1 || len(backup.Requests()) != 0 {
				t.Fatalf("primary calls=%d backup calls=%d", primary.calls.Load(), len(backup.Requests()))
			}
		})
	}
}

// A fallback that cannot serve the request (no image support here) is
// skipped for the next one (model.Unusable, the engine chain's rule).
func TestFallbackSkipsUnusableModels(t *testing.T) {
	bad := fake.New(fake.Config{Steps: []fake.Step{{Err: errors.New("provider down")}}})
	textOnly := fake.New(fake.Config{Steps: []fake.Step{text("cannot see")}})
	vision := fake.New(fake.Config{Steps: []fake.Step{text("a cat")}, Capabilities: model.Capabilities{Images: true}})
	a, _ := agentkit.New(bad, agentkit.WithMiddleware(agentkit.ModelFallback(textOnly, vision)))
	img := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("x")},
		{Type: schema.BlockText, Text: "what is it?"}}}
	res, err := a.Invoke(ctx, "", agentkit.UserMessages(img))
	if err != nil || res.Text() != "a cat" || len(textOnly.Requests()) != 0 {
		t.Fatalf("%q %v text-only calls=%d", res.Text(), err, len(textOnly.Requests()))
	}
}

func TestOutcomeUnknownAfterResumedApproval(t *testing.T) {
	ctx := context.Background()
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	deploy := tool.External("deploy", "deploy", func(context.Context, struct{}) (string, error) { return "deployed", nil })
	crash := atomic.Bool{}
	crash.Store(true)
	var notifyCalls atomic.Int32
	notify := tool.External("notify", "notify", func(ctx context.Context, _ struct{}) (string, error) {
		notifyCalls.Add(1)
		if crash.Load() {
			cancel()
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "sent", nil
	})
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"c1", "deploy", `{}`}),
		calls([3]string{"c2", "notify", `{}`}),
		text("done"),
	}})
	a, _ := agentkit.New(m, agentkit.WithTools(deploy, notify), agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"deploy": {}})))
	res, err := a.Invoke(cctx, "t", agentkit.Prompt("go"))
	if err != nil || !res.Interrupted() {
		t.Fatalf("first: %v %+v", err, res)
	}
	_, err = a.Invoke(cctx, "t", agentkit.ApproveAll(res))
	if err == nil {
		t.Fatal("cancelled run did not fail")
	}
	crash.Store(false)
	res, err = a.Invoke(ctx, "t", agentkit.Continue())
	if err != nil || len(agentkit.Requests(res)) != 1 || notifyCalls.Load() != 1 {
		t.Fatalf("recovery: %v requests=%+v calls=%d", err, agentkit.Requests(res), notifyCalls.Load())
	}
}

func TestAfterCommitRunsOnceAfterDurableCommit(t *testing.T) {
	var calls atomic.Int32
	hook := agentkit.BeforeAgent("after_commit_hook", func(ctx context.Context, c *agentkit.Context) error {
		kernel.AfterCommit(ctx, func() { calls.Add(1) })
		return nil
	})
	a, err := agentkit.New(fake.Script(text("done")), agentkit.WithMiddleware(hook))
	if err != nil {
		t.Fatal(err)
	}
	thread := "after-commit"
	if _, err := a.Invoke(ctx, thread, agentkit.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("after-commit calls = %d, want 1", calls.Load())
	}
	if _, err := a.State(ctx, thread); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("after-commit replay calls = %d, want 1", calls.Load())
	}
}

func TestApprovalsAreUniqueAcrossTurns(t *testing.T) {
	var runs atomic.Int32
	send := tool.External("send_mail", "send", func(context.Context, struct{}) (string, error) {
		runs.Add(1)
		return "sent", nil
	})
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"c1", "send_mail", `{}`}), text("one"),
		calls([3]string{"c2", "send_mail", `{}`}), text("two"),
	}})
	a, err := agentkit.New(m, agentkit.WithTools(send), agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"send_mail": {}})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "approval-turns", agentkit.Prompt("first"))
	if err != nil || !res.Interrupted() {
		t.Fatalf("first pause: %v %+v", err, res)
	}
	if res, err = a.Invoke(ctx, "approval-turns", agentkit.ApproveAll(res)); err != nil {
		t.Fatal(err)
	}
	res, err = a.Invoke(ctx, "approval-turns", agentkit.Prompt("second"))
	if err != nil || !res.Interrupted() || runs.Load() != 1 {
		t.Fatalf("second pause: err=%v interrupts=%+v runs=%d", err, res.Interrupts, runs.Load())
	}
}

func TestRetryableModelErrorRetriesOnContinue(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Err: schema.Errorf(schema.CodeProviderUnavailable, "provider down")},
		text("recovered"),
	}})
	a, err := agentkit.New(m)
	if err != nil {
		t.Fatal(err)
	}
	thread := "provider-retry"
	if _, err := a.Invoke(ctx, thread, agentkit.Prompt("go")); err == nil {
		t.Fatal("first provider failure missing")
	}
	res, err := a.Invoke(ctx, thread, agentkit.Continue())
	if err != nil || res.Text() != "recovered" {
		t.Fatalf("continue: %v %q", err, res.Text())
	}
	if len(m.Requests()) != 2 {
		t.Fatalf("model requests = %d, want 2", len(m.Requests()))
	}
}

func TestStepLimitEndsOnlyTheCurrentTurn(t *testing.T) {
	echo := tool.ReadOnly("echo", "echo", func(context.Context, struct{}) (string, error) { return "ok", nil })
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"c1", "echo", `{}`}),
		text("recovered"),
	}})
	a, err := agentkit.New(m, agentkit.WithTools(echo), agentkit.WithMaxSteps(2))
	if err != nil {
		t.Fatal(err)
	}
	thread := "step-limit-recovery"
	if _, err := a.Invoke(ctx, thread, agentkit.Prompt("loop")); !errors.Is(err, kernel.ErrRecursionLimit) {
		t.Fatalf("first error = %v, want ErrRecursionLimit", err)
	}
	res, err := a.Invoke(ctx, thread, agentkit.Prompt("fresh"))
	if err != nil || res.Text() != "recovered" {
		t.Fatalf("fresh input: %v %q", err, res.Text())
	}
}
