package middleware_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/middleware/mwtest"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// hasResult reports whether the history already holds a tool result.
func hasResult(c *runtime.ModelCall) bool {
	for _, h := range c.History() {
		for _, b := range h.Message.Content {
			if b.Type == schema.BlockToolResult {
				return true
			}
		}
	}
	return false
}

// lookupFirst calls lookup before the first model call (jump_to tools).
func lookupFirst(opts ...runtime.Option) runtime.Middleware {
	return runtime.BeforeModel("lookup_first", func(ctx context.Context, c *runtime.ModelCall) error {
		if !hasResult(c) {
			c.CallTools("lookup_first", runtime.PlannedCall{Name: "lookup", Input: json.RawMessage(`{"q":"order A1"}`)})
		}
		return nil
	}, opts...)
}

// CallTools replaces a model call with tool calls; they run through the
// normal pipeline and the model answers on the next turn with the result.
func TestCallToolsRunsToolsInsteadOfTheModel(t *testing.T) {
	var runs atomic.Int32
	v := newEnv(t, []runtime.Middleware{lookupFirst()}, []tool.Tool{counter("lookup", tool.EffectReadOnly, &runs, nil)}, text("A1 ships tomorrow"))
	rv := v.run(t, "lookup")
	if rv.Record.Status != store.RunSucceeded || rv.Record.Result != "A1 ships tomorrow" {
		t.Fatalf("run: %+v", rv.Record)
	}
	if runs.Load() != 1 || len(rv.Calls) != 1 || rv.Calls[0].Status != store.CallSucceeded || string(rv.Calls[0].Input) != `{"q":"order A1"}` {
		t.Fatalf("runs=%d calls=%+v", runs.Load(), rv.Calls)
	}
	reqs := v.fm.Requests()
	if len(reqs) != 1 {
		t.Fatalf("model calls = %d, want 1 (the first turn was the middleware's)", len(reqs))
	}
	var sawResult bool
	for _, m := range reqs[0].Messages {
		for _, b := range m.Content {
			sawResult = sawResult || (b.Type == schema.BlockToolResult && b.ToolCallID == rv.Calls[0].CallID)
		}
	}
	if !sawResult {
		t.Fatal("the model call did not see the planned call's result")
	}
	if !strings.Contains(strings.Join(notes(t, v.e, rv.Record.ID), ""), `"decision":"call_tools"`) {
		t.Fatalf("notes: %v", notes(t, v.e, rv.Record.ID))
	}
}

// Planned calls get no extra powers: a tool the agent was not given is
// refused, and a restricted middleware needs call_tools.
func TestCallToolsKeepsTheToolGrantAndPermissions(t *testing.T) {
	var runs atomic.Int32
	lookup := counter("lookup", tool.EffectReadOnly, &runs, nil)
	ungranted := newEnv(t, []runtime.Middleware{lookupFirst()}, []tool.Tool{lookup}, text("done"))
	rv := ungranted.run(t) // lookup not listed on the definition
	if runs.Load() != 0 || len(rv.Calls) != 1 || rv.Calls[0].Status != store.CallDenied || !strings.Contains(callText(rv.Calls[0]), "not available") {
		t.Fatalf("ungranted: runs=%d calls=%+v", runs.Load(), rv.Calls)
	}

	restricted := newEnv(t, runtime.Grant(runtime.Permissions{runtime.PermFinishRun}, lookupFirst()), []tool.Tool{lookup}, text("model answered"))
	rv = restricted.run(t, "lookup")
	if runs.Load() != 0 || len(rv.Calls) != 0 || rv.Record.Result != "model answered" ||
		!strings.Contains(strings.Join(notes(t, restricted.e, rv.Record.ID), ""), "permission denied: call_tools") {
		t.Fatalf("restricted: runs=%d calls=%+v notes=%v", runs.Load(), rv.Calls, notes(t, restricted.e, rv.Record.ID))
	}
}

// Invalid planned calls are noted and the model is called as usual.
func TestCallToolsRejectsInvalidCalls(t *testing.T) {
	bad := runtime.BeforeModel("bad_plan", func(ctx context.Context, c *runtime.ModelCall) error {
		c.CallTools("bad_plan", runtime.PlannedCall{Name: "lookup", Input: json.RawMessage(`[1]`)})
		return nil
	})
	v := newEnv(t, []runtime.Middleware{bad}, nil, text("fine"))
	rv := v.run(t)
	if rv.Record.Result != "fine" || len(rv.Calls) != 0 || !strings.Contains(strings.Join(notes(t, v.e, rv.Record.ID), ""), "JSON object input") {
		t.Fatalf("run=%+v notes=%v", rv.Record, notes(t, v.e, rv.Record.ID))
	}
}

// The contract suite compares planned calls between two preparations.
func TestCallToolsContract(t *testing.T) {
	mwtest.Check(t, []runtime.Middleware{lookupFirst()}, mwtest.DefaultCases()...)
	var n atomic.Int32
	flaky := runtime.BeforeModel("flaky_plan", func(ctx context.Context, c *runtime.ModelCall) error {
		if n.Add(1)%2 == 1 {
			c.CallTools("flaky_plan", runtime.PlannedCall{Name: "lookup"})
		}
		return nil
	})
	cs := mwtest.DefaultCases()[:1]
	if err := mwtest.CheckCase(t, []runtime.Middleware{flaky}, cs[0]); err == nil || !strings.Contains(err.Error(), "tool calls") {
		t.Fatalf("nondeterministic CallTools passed the contract: %v", err)
	}
}

func TestOptionsConfigureOneLineMiddleware(t *testing.T) {
	tl := counter("helper", tool.EffectReadOnly, new(atomic.Int32), nil)
	m := runtime.BeforeModel("opt", func(context.Context, *runtime.ModelCall) error { return nil },
		runtime.WithFailMode(runtime.FailClosed), runtime.WithState(), runtime.WithTools(tl), runtime.WithPrompt("use helper"),
		runtime.WithPlacement(runtime.Placement{Phase: runtime.PhaseGuard}))
	fm := m.(*runtime.FuncMiddleware)
	if fm.Fail != runtime.FailClosed || !fm.Stateful || len(fm.ToolsList) != 1 || fm.Prompt != "use helper" || fm.Place.Phase != runtime.PhaseGuard {
		t.Fatalf("options not applied: %+v", fm)
	}
	ce := runtime.DescribeChain([]runtime.Middleware{m}).Entries[0]
	if strings.Join(ce.Hooks, ",") != "system_prompt,before_model" || ce.Fail != "closed" || strings.Join(ce.Tools, ",") != "helper" {
		t.Fatalf("chain entry: %+v", ce)
	}
	b := runtime.Bundle("ticket", runtime.WithTools(tl), runtime.WithPrompt("p"))
	if ce := runtime.DescribeChain([]runtime.Middleware{b}); len(ce.Warnings) != 0 || strings.Join(ce.Entries[0].Hooks, ",") != "system_prompt" {
		t.Fatalf("bundle: %+v", ce)
	}
}

// listsOnly has every model hook method but lists only after_model: the
// engine must not call the others (HookLister contract).
type listsOnly struct{ before, after *atomic.Int32 }

func (listsOnly) Name() string    { return "lists_only" }
func (listsOnly) Hooks() []string { return []string{"after_model"} }
func (l listsOnly) BeforeModel(context.Context, *runtime.ModelCall) error {
	l.before.Add(1)
	return nil
}
func (l listsOnly) AfterModel(context.Context, *runtime.ModelCall, *schema.Message) error {
	l.after.Add(1)
	return nil
}

func TestEngineRunsOnlyTheHooksAMiddlewareTakesPartIn(t *testing.T) {
	var before, after atomic.Int32
	v := newEnv(t, []runtime.Middleware{listsOnly{&before, &after}}, nil, text("ok"))
	if rv := v.run(t); rv.Record.Status != store.RunSucceeded || before.Load() != 0 || after.Load() != 1 {
		t.Fatalf("status=%s before_model=%d after_model=%d", rv.Record.Status, before.Load(), after.Load())
	}
}

// Tool guards see the full spec of a tool a middleware bundles (its
// effect class included), not just its name.
func TestGuardsSeeTheSpecOfBundledTools(t *testing.T) {
	var runs atomic.Int32
	bundle := runtime.Bundle("ops", runtime.WithTools(counter("deploy", tool.EffectExec, &runs, nil)))
	var effect atomic.Value
	guard := runtime.BeforeToolCall("effect_guard", func(ctx context.Context, c *runtime.ToolCall) hooks.PreOutcome {
		effect.Store(string(c.Spec.Effect))
		if c.Spec.Effect == tool.EffectExec {
			return hooks.PreOutcome{Decision: hooks.DecDeny, Reason: "no exec"}
		}
		return hooks.PreOutcome{}
	})
	v := newEnv(t, []runtime.Middleware{bundle, guard}, nil, toolUse("c1", "deploy", `{}`), text("done"))
	rv := v.run(t)
	if effect.Load() != string(tool.EffectExec) || runs.Load() != 0 || len(rv.Calls) != 1 || rv.Calls[0].Status != store.CallDenied {
		t.Fatalf("effect=%v runs=%d calls=%+v", effect.Load(), runs.Load(), rv.Calls)
	}
}
