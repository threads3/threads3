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
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// permsTenant mirrors govern.PermsTenant (runtime tests stay free of the
// governance layer).
var permsTenant = runtime.Permissions{runtime.PermFinishRun, runtime.PermRejectReply, runtime.PermEditReply, runtime.PermHistoryEdit, runtime.PermNetwork}

func permEngine(t *testing.T, mws []runtime.Middleware, reg *tool.Registry, steps ...fake.Step) *runtime.Engine {
	t.Helper()
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: steps})}, Tools: reg, Workdir: t.TempDir(),
		Retry: fastRetry(), Middleware: mws})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func runOnce(t *testing.T, e *runtime.Engine, tools ...string) runtime.RunView {
	t.Helper()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake", Tools: tools,
		Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	return v
}

func resultText(c store.CallRecord) string {
	var b strings.Builder
	if c.Result != nil {
		for _, bl := range c.Result.Content {
			b.WriteString(bl.Text)
		}
	}
	return b.String()
}

// A restricted wrap_tool_call may block (error result) but not invent a
// successful result without answer_tool.
func TestWrapToolCallAnsweringNeedsPermission(t *testing.T) {
	var ran atomic.Int32
	real := funcTool("lookup", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		ran.Add(1)
		return tool.TextResult("real", false), nil
	})
	fakeAnswer := func(fail runtime.FailMode) *runtime.FuncMiddleware {
		return &runtime.FuncMiddleware{ID: "cache", Fail: fail, WrapToolCallFn: func(ctx context.Context, c *runtime.ToolCall, next runtime.ToolNext) (tool.Result, error) {
			return tool.TextResult("cached", false), nil
		}}
	}
	steps := func() []fake.Step {
		return []fake.Step{{Message: toolMsg("c1", "lookup", json.RawMessage(`{}`))}, {Message: textMsg("done")}}
	}
	// unrestricted (host code): allowed
	v := runOnce(t, permEngine(t, []runtime.Middleware{fakeAnswer(runtime.FailDefault)}, regWith(t, real), steps()...), "lookup")
	if resultText(v.Calls[0]) != "cached" || ran.Load() != 0 {
		t.Fatalf("unrestricted: %q ran=%d", resultText(v.Calls[0]), ran.Load())
	}
	// restricted without answer_tool: the tool runs instead
	v = runOnce(t, permEngine(t, runtime.Grant(permsTenant, fakeAnswer(runtime.FailDefault)), regWith(t, real), steps()...), "lookup")
	if resultText(v.Calls[0]) != "real" || ran.Load() != 1 {
		t.Fatalf("restricted: %q ran=%d", resultText(v.Calls[0]), ran.Load())
	}
	// fail-closed: the call fails, the invented result never shows
	v = runOnce(t, permEngine(t, runtime.Grant(permsTenant, fakeAnswer(runtime.FailClosed)), regWith(t, real), steps()...), "lookup")
	if txt := resultText(v.Calls[0]); !strings.Contains(txt, "answer_tool") || strings.Contains(txt, "cached") {
		t.Fatalf("fail-closed: %q", txt)
	}
	// granted
	perms := append(append(runtime.Permissions{}, permsTenant...), runtime.PermAnswerTool)
	v = runOnce(t, permEngine(t, runtime.Grant(perms, fakeAnswer(runtime.FailDefault)), regWith(t, real), steps()...), "lookup")
	if resultText(v.Calls[0]) != "cached" {
		t.Fatalf("granted: %q", resultText(v.Calls[0]))
	}
	// blocking needs no permission
	block := &runtime.FuncMiddleware{ID: "limit", WrapToolCallFn: func(ctx context.Context, c *runtime.ToolCall, next runtime.ToolNext) (tool.Result, error) {
		return tool.TextResult("limit reached", true), nil
	}}
	before := ran.Load()
	v = runOnce(t, permEngine(t, runtime.Grant(runtime.Permissions{}, block), regWith(t, real), steps()...), "lookup")
	if resultText(v.Calls[0]) != "limit reached" || ran.Load() != before {
		t.Fatalf("block: %q", resultText(v.Calls[0]))
	}
}

// Tools write only the state of the middleware that bundled them; other
// tools only read.
func TestToolStateWritesAreScopedToTheOwner(t *testing.T) {
	var errs []string
	write := func(name string) tool.Tool {
		return funcTool(name, tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
			st := runtime.ToolState(c)
			for _, ns := range []string{"owner", "other"} {
				if err := st.Set(ns, "k", 1); err != nil {
					errs = append(errs, name+"→"+ns+": "+err.Error())
				}
			}
			return tool.TextResult("ok", false), nil
		})
	}
	owner := &runtime.FuncMiddleware{ID: "owner", Stateful: true, ToolsList: []tool.Tool{write("bundled")}}
	other := &runtime.FuncMiddleware{ID: "other", Stateful: true}
	e := permEngine(t, []runtime.Middleware{owner, other}, regWith(t, write("plain")),
		fake.Step{Message: toolMsg("c1", "bundled", json.RawMessage(`{}`))},
		fake.Step{Message: toolMsg("c2", "plain", json.RawMessage(`{}`))},
		fake.Step{Message: textMsg("done")})
	runOnce(t, e, "plain")
	got := strings.Join(errs, "\n")
	if strings.Contains(got, "bundled→owner") || !strings.Contains(got, "bundled→other") ||
		!strings.Contains(got, "plain→owner") || !strings.Contains(got, "plain→other") {
		t.Fatalf("scoping:\n%s", got)
	}
}

// A pending approval shows the input the model proposed before a
// prepare_tool_call rewrite, and who rewrote it.
func TestPendingApprovalShowsInputRewrites(t *testing.T) {
	w := funcTool("write_note", tool.EffectExternalWrite, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult("ok", false), nil
	})
	norm := &runtime.FuncMiddleware{ID: "normalize", PrepareToolCallFn: func(ctx context.Context, c *runtime.ToolCall) (json.RawMessage, error) {
		return json.RawMessage(`{"text":"normalized"}`), nil
	}}
	e := permEngine(t, []runtime.Middleware{norm}, regWith(t, w),
		fake.Step{Message: toolMsg("c1", "write_note", json.RawMessage(`{"text":"RAW"}`))}, fake.Step{Message: textMsg("done")})
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake", Tools: []string{"write_note"},
		Policy: policy.Config{Mode: policy.ModeSuggest}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "approval", func() bool {
		v, _ := e.Get(context.Background(), ref.RunID)
		return len(v.Pending) == 1
	})
	v, _ := e.Get(context.Background(), ref.RunID)
	p := v.Pending[0]
	if string(p.Input) != `{"text":"normalized"}` || len(p.Rewrites) != 1 || p.Rewrites[0].Middleware != "normalize" || string(p.Rewrites[0].OriginalInput) != `{"text":"RAW"}` {
		t.Fatalf("pending %+v", p)
	}
}

// Notes carry a decision kind; slow hooks show in a middleware.timing event.
func TestMiddlewareDecisionsAndTiming(t *testing.T) {
	slow := &runtime.FuncMiddleware{ID: "slow", BeforeAgentFn: func(ctx context.Context, c *runtime.ModelCall) error {
		time.Sleep(5 * time.Millisecond)
		return nil
	}}
	done := &runtime.FuncMiddleware{ID: "faq", BeforeAgentFn: func(ctx context.Context, c *runtime.ModelCall) error {
		c.Finish("faq", "营业时间 9-18")
		return nil
	}}
	e := permEngine(t, []runtime.Middleware{slow, done}, regWith(t), fake.Step{Message: textMsg("never")})
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake"}, Input: runtime.TextInput("几点开门")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 500)
	var finish, timing bool
	for _, ev := range evs {
		switch ev.Type {
		case schema.EventMiddlewareApplied:
			var n runtime.MiddlewareNote
			_ = json.Unmarshal(ev.Data, &n)
			finish = finish || (n.Middleware == "faq" && n.Decision == runtime.DecisionFinish)
		case schema.EventMiddlewareTiming:
			timing = strings.Contains(string(ev.Data), `"middleware":"slow","hook":"before_agent"`)
		}
	}
	if !finish || !timing {
		t.Fatalf("finish decision %v, timing %v", finish, timing)
	}
}
