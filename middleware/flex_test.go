package middleware_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/threads3/framework/agentkit"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func names(mws []runtime.Middleware) string {
	var out []string
	for _, m := range mws {
		out = append(out, m.Name())
	}
	return strings.Join(out, ",")
}

func named(name string, p runtime.Placement) runtime.Middleware {
	return &runtime.FuncMiddleware{ID: name, Place: p}
}

func TestStackOrdersByPhaseConstraintsAndPosition(t *testing.T) {
	chain, err := middleware.NewStack(
		middleware.ReplyRedact{}, middleware.ToolRetry{}, middleware.ToolLimit{}, middleware.KeywordReply{},
		named("tail", runtime.Placement{}), middleware.ModelLimit{}, middleware.ReplyCheck{},
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	if got := names(chain); got != "keyword_reply,model_limit,tool_limit,tool_retry,reply_check,reply_redact,tail" {
		t.Fatalf("order %s", got)
	}
}

func TestStackEditsByName(t *testing.T) {
	base := []runtime.Middleware{middleware.ToolLimit{}, middleware.ToolRetry{}, middleware.ClearToolResults{}}
	chain, err := middleware.NewStack(base...).
		Replace("clear_tool_results", named("my_editor", runtime.Placement{})).
		InsertAfter("tool_limit", named("audit", runtime.Placement{})).
		InsertBefore("tool_limit", named("pre", runtime.Placement{})).
		Remove("tool_retry").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	// my_editor keeps clear_tool_results' context phase (before the tool phase)
	if got := names(chain); got != "my_editor,pre,tool_limit,audit" {
		t.Fatalf("order %s", got)
	}
}

func TestStackReportsMistakes(t *testing.T) {
	if _, err := middleware.NewStack(middleware.ToolLimit{}).Remove("nope").Build(); err == nil || !strings.Contains(err.Error(), "no middleware") {
		t.Fatalf("unknown name: %v", err)
	}
	if _, err := middleware.NewStack(named("x", runtime.Placement{}), named("x", runtime.Placement{})).Replace("x", middleware.ToolLimit{}).Build(); err == nil || !strings.Contains(err.Error(), "more than one") {
		t.Fatalf("ambiguous name: %v", err)
	}
	// after a later-phase entry while sitting in an earlier phase: contradiction
	_, err := middleware.NewStack(middleware.ToolLimit{}, named("early", runtime.Placement{Phase: runtime.PhaseGuard, After: []string{"tool_limit"}})).Build()
	if err == nil || !strings.Contains(err.Error(), "contradict") {
		t.Fatalf("cycle: %v", err)
	}
	// constraints on absent names are ignored
	if _, err := middleware.NewStack(named("a", runtime.Placement{After: []string{"ghost"}})).Build(); err != nil {
		t.Fatal(err)
	}
}

func TestConfigCustomPlacement(t *testing.T) {
	govern.Register(govern.CustomEntry{Name: "early_custom", Build: func(json.RawMessage, govern.BuildEnv) (agentkit.Middleware, error) {
		return agentkit.BeforeModel("early_custom", func(context.Context, *agentkit.Context) error { return nil }), nil
	}})
	t.Cleanup(func() { govern.Unregister("early_custom") })
	c, err := govern.Parse([]byte(`{"tool_limit":{"per_run":{"x":1}},"keyword_reply":{"rules":[{"pattern":"hi","reply":"yo"}]},
		"custom":[{"name":"early_custom","place":{"phase":10,"before":["keyword_reply"]}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range c.BuildChain(govern.BuildEnv{}).Agent {
		got = append(got, m.Name())
	}
	if strings.Join(got, ",") != "early_custom,keyword_reply,tool_limit" {
		t.Fatalf("order %s", got)
	}
	if _, err := govern.Parse([]byte(`{"tool_limit":{"per_run":{"x":1}},"custom":[{"name":"early_custom","place":{"phase":10,"after":["tool_limit"]}}]}`)); err == nil {
		t.Fatal("contradictory placement must be rejected")
	}
	if _, err := govern.Parse([]byte(`{"custom":[{"name":"early_custom","place":{"phase":15}}]}`)); err == nil {
		t.Fatal("unknown phase must be rejected")
	}
}

func TestFailModeOpenSkipsClosedFailsTheRun(t *testing.T) {
	boom := func(ctx context.Context, c *runtime.ModelCall) error { return errors.New("boom") }
	open := newEnv(t, []runtime.Middleware{runtime.BeforeModel("flaky", boom)}, nil, text("fine"))
	if rv := open.run(t); rv.Record.Status != store.RunSucceeded || !strings.Contains(strings.Join(notes(t, open.e, rv.Record.ID), ""), "error: boom") {
		t.Fatalf("fail-open: %+v", rv.Record)
	}
	closed := newEnv(t, []runtime.Middleware{&runtime.FuncMiddleware{ID: "strict", Fail: runtime.FailClosed, BeforeModelFn: boom}}, nil, text("never"))
	rv := closed.run(t)
	if rv.Record.Status != store.RunFailed || rv.Record.Error == nil || !strings.Contains(rv.Record.Error.Message, "strict") || len(closed.fm.Requests()) != 0 {
		t.Fatalf("fail-closed: %+v err=%+v calls=%d", rv.Record, rv.Record.Error, len(closed.fm.Requests()))
	}
	// a panicking after_model with FailClosed: the reply is never persisted
	pan := newEnv(t, []runtime.Middleware{&runtime.FuncMiddleware{ID: "pan", Fail: runtime.FailClosed,
		AfterModelFn: func(ctx context.Context, c *runtime.ModelCall, m *schema.Message) error { panic("bad") }}}, nil, text("secret"))
	rv = pan.run(t)
	if rv.Record.Status != store.RunFailed {
		t.Fatalf("panic: %+v", rv.Record)
	}
	for _, m := range rv.Messages {
		if m.Message.Role == schema.RoleAssistant {
			t.Fatalf("rejected reply persisted: %+v", m.Message)
		}
	}
}

func TestPanickingGuardFailsClosedByDefault(t *testing.T) {
	var runs atomic.Int32
	v := newEnv(t, []runtime.Middleware{runtime.BeforeToolCall("guard", func(ctx context.Context, c *runtime.ToolCall) hooks.PreOutcome { panic("oops") })},
		[]tool.Tool{counter("search", tool.EffectReadOnly, &runs, nil)}, toolUse("c1", "search", `{}`), text("done"))
	rv := v.run(t, "search")
	if runs.Load() != 0 || len(rv.Calls) != 1 || rv.Calls[0].Status != store.CallDenied {
		t.Fatalf("runs=%d calls=%+v", runs.Load(), rv.Calls)
	}
	var open atomic.Int32
	v = newEnv(t, []runtime.Middleware{&runtime.FuncMiddleware{ID: "guard", Fail: runtime.FailOpen,
		BeforeToolCallFn: func(ctx context.Context, c *runtime.ToolCall) hooks.PreOutcome { panic("oops") }}},
		[]tool.Tool{counter("search", tool.EffectReadOnly, &open, nil)}, toolUse("c1", "search", `{}`), text("done"))
	if rv := v.run(t, "search"); open.Load() != 1 || rv.Calls[0].Status != store.CallSucceeded {
		t.Fatalf("fail-open guard: runs=%d calls=%+v", open.Load(), rv.Calls)
	}
}

func TestPrepareToolCallRewritesBeforePolicyAndPersists(t *testing.T) {
	var got atomic.Value
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			got.Store(string(c.Input))
			return tool.TextResult("ok", false), nil
		})
	var guardSaw atomic.Value
	prep := runtime.PrepareToolCall("normalize", func(ctx context.Context, c *runtime.ToolCall) (json.RawMessage, error) {
		return json.RawMessage(`{"path":"/ws/a.txt"}`), nil
	})
	guard := runtime.BeforeToolCall("seen", func(ctx context.Context, c *runtime.ToolCall) hooks.PreOutcome {
		guardSaw.Store(string(c.Input))
		return hooks.PreOutcome{}
	})
	v := newEnv(t, []runtime.Middleware{prep, guard}, []tool.Tool{echo}, toolUse("c1", "echo", `{"path":"a.txt"}`), text("done"))
	rv := v.run(t, "echo")
	want := `{"path":"/ws/a.txt"}`
	if got.Load() != want || guardSaw.Load() != want || string(rv.Calls[0].Input) != want {
		t.Fatalf("tool=%v guard=%v call=%s", got.Load(), guardSaw.Load(), rv.Calls[0].Input)
	}
	var stored string
	for _, m := range rv.Messages {
		for _, b := range m.Message.Content {
			if b.Type == schema.BlockToolUse {
				stored = string(b.Input)
			}
		}
	}
	if stored != want || !strings.Contains(strings.Join(notes(t, v.e, rv.Record.ID), ""), `was: {\"path\":\"a.txt\"}`) {
		t.Fatalf("stored=%s notes=%v", stored, notes(t, v.e, rv.Record.ID))
	}
	// a non-object rewrite is refused (fail-open: the input stays)
	bad := newEnv(t, []runtime.Middleware{runtime.PrepareToolCall("bad", func(ctx context.Context, c *runtime.ToolCall) (json.RawMessage, error) {
		return json.RawMessage(`[1]`), nil
	})}, []tool.Tool{echo}, toolUse("c1", "echo", `{"path":"a.txt"}`), text("done"))
	if rv := bad.run(t, "echo"); string(rv.Calls[0].Input) != `{"path":"a.txt"}` {
		t.Fatalf("bad rewrite applied: %s", rv.Calls[0].Input)
	}
}

func TestUseModelRoutesWithFallbackAndChainEvent(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	primary := fake.New(fake.Config{Steps: []fake.Step{text("from primary")}})
	small := fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "small"}, Steps: []fake.Step{text("from small"),
		{Err: schema.Errorf(schema.CodeProviderUnavailable, "down")}}})
	route := runtime.BeforeModel("router", func(ctx context.Context, c *runtime.ModelCall) error {
		c.UseModel("router", "small")
		return nil
	})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, Models: map[string]model.Model{"fake": primary, "small": small}, DefaultModel: "fake",
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Middleware: []runtime.Middleware{route, middleware.ToolLimit{PerRun: map[string]int{"x": 1}}},
		Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rv, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if rv.Record.Result != "from small" || len(primary.Requests()) != 0 {
		t.Fatalf("result=%q primary calls=%d", rv.Record.Result, len(primary.Requests()))
	}
	evs, _ := e.ReadEvents(ctx, ref.RunID, 0, 500)
	chains, model := 0, ""
	for _, ev := range evs {
		switch ev.Type {
		case schema.EventMiddlewareChain:
			chains++
			var info runtime.ChainInfo
			if json.Unmarshal(ev.Data, &info) != nil || !strings.HasPrefix(info.Digest, "sha256:") || len(info.Entries) != 2 ||
				info.Entries[1].Name != "tool_limit" || info.Entries[1].ConfigDigest == "" || info.Entries[0].Hooks[0] != "before_model" {
				t.Fatalf("chain %s", ev.Data)
			}
		case schema.EventMessageCompleted:
			var d struct{ Model string }
			_ = json.Unmarshal(ev.Data, &d)
			model = d.Model
		}
	}
	if chains != 1 || model != "fake/small" {
		t.Fatalf("chains=%d model=%q", chains, model)
	}
	// the routed model failing falls back to the definition's primary
	ref, err = e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("again")})
	if err != nil {
		t.Fatal(err)
	}
	if rv, err = e.WaitTerminal(ctx, ref.RunID); err != nil || rv.Record.Result != "from primary" {
		t.Fatalf("fallback: %v %+v", err, rv.Record)
	}
	if runtime.DescribeChain([]runtime.Middleware{middleware.ToolLimit{PerRun: map[string]int{"x": 1}}}).Digest ==
		runtime.DescribeChain([]runtime.Middleware{middleware.ToolLimit{PerRun: map[string]int{"x": 2}}}).Digest {
		t.Fatal("the digest must change with the config")
	}
}

var toolHits = runtime.NewReducedKey("hit_counter", "hits", runtime.ReduceSum[int]())

func TestReducedStateCountsEveryParallelToolCall(t *testing.T) {
	var runs atomic.Int32
	counterMW := &runtime.FuncMiddleware{ID: "hit_counter", Stateful: true,
		WrapToolCallFn: func(ctx context.Context, c *runtime.ToolCall, next runtime.ToolNext) (tool.Result, error) {
			if err := toolHits.Update(c.State, 1); err != nil {
				return tool.Result{}, err
			}
			return next(ctx)
		}}
	multi := fake.Step{Message: &schema.Message{ID: "m-multi", Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
		{Type: schema.BlockToolUse, ToolCallID: "p1", ToolName: "search", Input: json.RawMessage(`{"q":1}`)},
		{Type: schema.BlockToolUse, ToolCallID: "p2", ToolName: "search", Input: json.RawMessage(`{"q":2}`)},
		{Type: schema.BlockToolUse, ToolCallID: "p3", ToolName: "search", Input: json.RawMessage(`{"q":3}`)},
		{Type: schema.BlockToolUse, ToolCallID: "p4", ToolName: "search", Input: json.RawMessage(`{"q":4}`)},
	}}}
	v := newEnv(t, []runtime.Middleware{counterMW}, []tool.Tool{counter("search", tool.EffectReadOnly, &runs, nil)}, multi, text("done"))
	rv := v.run(t, "search")
	evs, _ := v.e.ReadEvents(context.Background(), rv.Record.ID, 0, 1000)
	var ws []runtime.StateWrite
	for _, ev := range evs {
		if ev.Type == schema.EventMiddlewareState {
			var w runtime.StateWrite
			if json.Unmarshal(ev.Data, &w) == nil {
				ws = append(ws, w)
			}
		}
	}
	if n, _ := toolHits.Get(runtime.NewState(ws...)); runs.Load() != 4 || n != 4 {
		t.Fatalf("tool runs=%d counted=%d writes=%+v", runs.Load(), n, ws)
	}
}

func TestHistoryEditValidationAndLoopGuard(t *testing.T) {
	// folding through the assistant tool_use would orphan its tool_result
	breaker := func(fail runtime.FailMode) runtime.Middleware {
		return &runtime.FuncMiddleware{ID: "breaker", Fail: fail, BeforeModelFn: func(ctx context.Context, c *runtime.ModelCall) error {
			h := c.History()
			for _, hm := range h {
				if hm.Message.Role == schema.RoleAssistant {
					c.ProposeHistoryEdit("breaker", runtime.HistoryEdit{ThroughSeq: hm.Seq, Summary: "s"})
				}
			}
			return nil
		}}
	}
	var runs atomic.Int32
	open := newEnv(t, []runtime.Middleware{breaker(runtime.FailOpen)}, []tool.Tool{counter("search", tool.EffectReadOnly, &runs, nil)},
		toolUse("c1", "search", `{}`), text("done"))
	rv := open.run(t, "search")
	if rv.Record.Status != store.RunSucceeded || rv.Record.ContextStartSeq > 1 || !strings.Contains(strings.Join(notes(t, open.e, rv.Record.ID), ""), "history edit rejected") {
		t.Fatalf("fail-open: %+v notes=%v", rv.Record, notes(t, open.e, rv.Record.ID))
	}
	closed := newEnv(t, []runtime.Middleware{breaker(runtime.FailClosed)}, []tool.Tool{counter("search", tool.EffectReadOnly, &runs, nil)},
		toolUse("c1", "search", `{}`), text("done"))
	if rv := closed.run(t, "search"); rv.Record.Status != store.RunFailed || !strings.Contains(rv.Record.Error.Message, "breaker") {
		t.Fatalf("fail-closed: %+v", rv.Record)
	}

	// a hook proposing on every history gets one edit per turn, not a loop
	edits := 0
	greedy := runtime.BeforeModel("greedy", func(ctx context.Context, c *runtime.ModelCall) error {
		if h := c.History(); len(h) > 0 {
			c.ProposeHistoryEdit("greedy", runtime.HistoryEdit{ThroughSeq: h[len(h)-1].Seq, Summary: "everything so far"})
		}
		return nil
	})
	g := newEnv(t, []runtime.Middleware{greedy}, nil, text("answer"))
	rv = g.run(t)
	evs, _ := g.e.ReadEvents(context.Background(), rv.Record.ID, 0, 500)
	for _, ev := range evs {
		if ev.Type == schema.EventHistoryEdited {
			edits++
		}
	}
	if rv.Record.Status != store.RunSucceeded || edits != 1 || len(g.fm.Requests()) != 1 ||
		g.fm.Requests()[0].Messages[0].Content[0].Text != "everything so far" {
		t.Fatalf("status=%s edits=%d reqs=%d", rv.Record.Status, edits, len(g.fm.Requests()))
	}
}

func TestOnlyOfferedToolsRun(t *testing.T) {
	var searched, secret atomic.Int32
	// tool_selector-style narrowing: the middleware hides "search" this turn
	hide := runtime.BeforeModel("hide", func(ctx context.Context, c *runtime.ModelCall) error {
		var keep []model.ToolDef
		for _, d := range c.Request.Tools {
			if d.Name != "search" {
				keep = append(keep, d)
			}
		}
		c.Request.Tools = keep
		return nil
	})
	v := newEnv(t, []runtime.Middleware{hide},
		[]tool.Tool{counter("search", tool.EffectReadOnly, &searched, nil), counter("secret", tool.EffectReadOnly, &secret, nil), counter("ok", tool.EffectReadOnly, &searched, nil)},
		toolUse("c1", "secret", `{}`), toolUse("c2", "search", `{}`), text("done"))
	rv := v.run(t, "search", "ok")
	// "secret" was never granted: denied; "search" is granted but hidden
	// this turn: tool selection is about relevance, the grant still holds
	if secret.Load() != 0 || searched.Load() != 1 || len(rv.Calls) != 2 || rv.Calls[0].Status != store.CallDenied ||
		!strings.Contains(callText(rv.Calls[0]), "not available") || rv.Calls[1].Status != store.CallSucceeded {
		t.Fatalf("secret=%d searched=%d calls=%+v", secret.Load(), searched.Load(), rv.Calls)
	}
}

var turnHits = runtime.NewReducedKey("turn_counter", "hits", runtime.ReduceSum[int]())

// State writes commit with the work they belong to: a turn whose model
// call fails records none; a committed turn records its writes once.
func TestStateWritesCommitWithTheTurn(t *testing.T) {
	count := &runtime.FuncMiddleware{ID: "turn_counter", Stateful: true, BeforeModelFn: func(ctx context.Context, c *runtime.ModelCall) error {
		return turnHits.Update(c.State, 1)
	}}
	stateEvents := func(v env, runID string) int {
		evs, _ := v.e.ReadEvents(context.Background(), runID, 0, 500)
		n := 0
		for _, ev := range evs {
			if ev.Type == schema.EventMiddlewareState {
				n++
			}
		}
		return n
	}
	failing := newEnv(t, []runtime.Middleware{count}, nil, fake.Step{Err: schema.Errorf(schema.CodeInvalidInput, "bad request")})
	rv := failing.run(t)
	if rv.Record.Status != store.RunFailed || stateEvents(failing, rv.Record.ID) != 0 {
		t.Fatalf("failed turn recorded state: status=%s events=%d", rv.Record.Status, stateEvents(failing, rv.Record.ID))
	}
	ok := newEnv(t, []runtime.Middleware{count}, nil, text("one"))
	rv = ok.run(t)
	if stateEvents(ok, rv.Record.ID) != 1 {
		t.Fatalf("committed turn: events=%d", stateEvents(ok, rv.Record.ID))
	}
}

var notesTaken = runtime.NewReducedKey("notebook", "notes", runtime.ReduceAppend[string](10))

// A tool reads and writes the task's middleware state (ToolRuntime.state);
// its writes commit with its result and the next turn sees them.
func TestToolsReadAndWriteMiddlewareState(t *testing.T) {
	take := tool.Func(tool.Spec{Name: "take_note", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			st := runtime.ToolState(c)
			if st == nil {
				return tool.TextResult("no state", true), nil
			}
			var in struct{ Text string }
			_ = json.Unmarshal(c.Input, &in)
			if err := notesTaken.Update(st, []string{in.Text}); err != nil {
				return tool.Result{}, err
			}
			all, _ := notesTaken.Get(st)
			return tool.TextResult(fmt.Sprintf("%d note(s)", len(all)), false), nil
		})
	var seen atomic.Value
	notebook := &runtime.FuncMiddleware{ID: "notebook", Stateful: true, ToolsList: []tool.Tool{take},
		BeforeModelFn: func(ctx context.Context, c *runtime.ModelCall) error {
			all, _ := notesTaken.Get(c.State)
			seen.Store(strings.Join(all, ","))
			return nil
		}}
	v := newEnv(t, []runtime.Middleware{notebook}, nil,
		toolUse("c1", "take_note", `{"text":"a"}`), toolUse("c2", "take_note", `{"text":"b"}`), text("done"))
	rv := v.run(t)
	if callText(rv.Calls[1]) != "2 note(s)" || seen.Load() != "a,b" {
		t.Fatalf("tool result=%q before_model saw %v", callText(rv.Calls[1]), seen.Load())
	}
	// without a stateful chain the tool gets no state
	plain := newEnv(t, []runtime.Middleware{&runtime.FuncMiddleware{ID: "notebook", ToolsList: []tool.Tool{take}}}, nil,
		toolUse("c1", "take_note", `{"text":"a"}`), text("done"))
	if rv := plain.run(t); callText(rv.Calls[0]) != "no state" {
		t.Fatalf("stateless chain: %q", callText(rv.Calls[0]))
	}
}
