package runtime_test

// Per-definition declarative hook policies (runtime.Config.DefinitionHooks):
// resolved from Definition.Extensions, merged with the engine-wide runner
// (strictest wins) and evaluated in-process.

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

const policyExt = "test.hooks"

func policyResolver(def agent.Definition, effectOf func(string) string) runtime.HookRunner {
	raw, ok := def.Extensions[policyExt]
	if !ok {
		return nil
	}
	p, err := hooks.ParsePolicy(raw)
	if err != nil {
		return nil
	}
	r, err := hooks.NewPolicyRunner(p, effectOf)
	if err != nil {
		return nil
	}
	return r
}

// withPolicy returns autoDef("echo") carrying the policy JSON.
func withPolicy(rules string) agent.Definition {
	d := autoDef("echo")
	d.Extensions = map[string]json.RawMessage{policyExt: json.RawMessage(`{"rules":` + rules + `}`)}
	return d
}

// policyEngine builds an engine whose echo tool counts its executions and
// echoes `text` plus a secret-looking suffix; base is the optional
// engine-wide runner.
func policyEngine(t *testing.T, base runtime.HookRunner, runs *atomic.Int32, steps ...fake.Step) *runtime.Engine {
	t.Helper()
	st := testStore(t)
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		runs.Add(1)
		var in map[string]any
		_ = json.Unmarshal(c.Input, &in)
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "echo:" + in["text"].(string) + " token=abc123"}}}, nil
	})
	cfg := runtime.Config{Store: st, Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: steps})},
		DefaultModel: "fake", Tools: regWith(t, echo), Workdir: t.TempDir(), Retry: fastRetry(),
		Hooks: base, DefinitionHooks: policyResolver}
	e, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func submitWith(t *testing.T, e *runtime.Engine, def agent.Definition) runtime.RunRef {
	t.Helper()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func callWith(text string) fake.Step {
	return fake.Step{Message: toolMsg("c1", "echo", json.RawMessage(`{"text":"`+text+`"}`))}
}

func TestPolicyPreDenyBlocksTheCall(t *testing.T) {
	var runs atomic.Int32
	e := policyEngine(t, nil, &runs, callWith("my secret"), fake.Step{Message: textMsg("done")})
	ref := submitWith(t, e, withPolicy(`[{"name":"no secrets","event":"pre","action":"deny","tools":["echo"],
		"when":[{"field":"input.text","op":"contains","value":"secret"}],"message":"no secrets"}]`))
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Calls) != 1 || v.Calls[0].Status != store.CallDenied ||
		!strings.Contains(callText(v, 0), "tool call blocked by hook: no secrets") {
		t.Fatalf("calls: %+v", v.Calls)
	}
	if runs.Load() != 0 {
		t.Fatalf("a denied call must never execute (ran %d times)", runs.Load())
	}
	var traced bool
	for _, ev := range hookEvents(t, e, ref.RunID) {
		if ev.Type == schema.EventHookRan && strings.Contains(string(ev.Data), `"matcher":"no secrets"`) {
			traced = true
		}
	}
	if !traced {
		t.Fatal("expected a hook.ran event naming the rule")
	}
}

func TestPolicyPreAskRequestsApprovalThenRuns(t *testing.T) {
	var runs atomic.Int32
	e := policyEngine(t, nil, &runs, callWith("hello"), fake.Step{Message: textMsg("done")})
	ref := submitWith(t, e, withPolicy(`[{"event":"pre","action":"ask","effects":["read_only"],"message":"confirm me"}]`))
	waitFor(t, "policy ask approval", func() bool {
		v, _ := e.Get(context.Background(), ref.RunID)
		return len(v.Pending) == 1
	})
	if runs.Load() != 0 {
		t.Fatal("must not run before approval")
	}
	var reason string
	for _, ev := range hookEvents(t, e, ref.RunID) {
		if ev.Type == schema.EventApprovalRequested {
			var d map[string]any
			_ = json.Unmarshal(ev.Data, &d)
			reason, _ = d["reason"].(string)
		}
	}
	if !strings.Contains(reason, "confirm me") {
		t.Fatalf("approval reason: %q", reason)
	}
	v, _ := e.Get(context.Background(), ref.RunID)
	if err := e.Decide(context.Background(), runtime.Decision{CallID: v.Pending[0].CallID, Approve: true, ExpectedArgsHash: v.Pending[0].ArgsHash}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.WaitTerminal(context.Background(), ref.RunID); err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 1 {
		t.Fatalf("approved call should run once (ran %d)", runs.Load())
	}
}

func TestPolicyPostRedactsTheStoredResult(t *testing.T) {
	var runs atomic.Int32
	e := policyEngine(t, nil, &runs, callWith("hello"), fake.Step{Message: textMsg("done")})
	ref := submitWith(t, e, withPolicy(`[{"name":"mask tokens","event":"post","action":"redact","pattern":"token=\\w+","message":"token=***"}]`))
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	got := callText(v, 0)
	if !strings.Contains(got, "echo:hello token=***") || strings.Contains(got, "abc123") {
		t.Fatalf("the stored result must be redacted, got %q", got)
	}
	var traced bool
	for _, ev := range hookEvents(t, e, ref.RunID) {
		if ev.Type == schema.EventHookRan && strings.Contains(string(ev.Data), `"matcher":"mask tokens"`) {
			traced = true
		}
	}
	if !traced {
		t.Fatal("expected a hook.ran event naming the rule")
	}
}

// The engine-wide runner and the definition policy merge: strictest wins.
func TestPolicyDenyBeatsEngineAsk(t *testing.T) {
	var runs atomic.Int32
	base := hookRunner(t, `{"hooks":{"PreToolUse":[{"matcher":"echo","command":"echo '{\"decision\":\"ask\",\"reason\":\"engine asks\"}'","timeout":5}]}}`)
	e := policyEngine(t, base, &runs, callWith("hello"), fake.Step{Message: textMsg("done")})
	ref := submitWith(t, e, withPolicy(`[{"event":"pre","action":"deny","message":"policy says no"}]`))
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Calls) != 1 || v.Calls[0].Status != store.CallDenied || len(v.Pending) != 0 ||
		!strings.Contains(callText(v, 0), "policy says no") || runs.Load() != 0 {
		t.Fatalf("calls=%+v pending=%d ran=%d", v.Calls, len(v.Pending), runs.Load())
	}
}

// Policies belong to their definition: another agent on the same engine
// is untouched, and the engine-wide post hook still applies to both.
func TestPolicyIsPerDefinition(t *testing.T) {
	var runs atomic.Int32
	base := hookRunner(t, `{"hooks":{"PostToolUse":[{"matcher":"echo","command":"echo BASE","timeout":5}]}}`)
	e := policyEngine(t, base, &runs,
		callWith("one"), fake.Step{Message: textMsg("done")},
		fake.Step{Message: toolMsg("c2", "echo", json.RawMessage(`{"text":"two"}`))}, fake.Step{Message: textMsg("done")})
	guarded := submitWith(t, e, withPolicy(`[{"event":"pre","action":"deny","message":"guarded"}]`))
	v1, err := e.WaitTerminal(context.Background(), guarded.RunID)
	if err != nil {
		t.Fatal(err)
	}
	free := submitWith(t, e, autoDef("echo"))
	v2, err := e.WaitTerminal(context.Background(), free.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v1.Calls[0].Status != store.CallDenied {
		t.Fatalf("guarded agent: %+v", v1.Calls)
	}
	if v2.Calls[0].Status != store.CallSucceeded || !strings.Contains(callText(v2, 0), "[hook] BASE") {
		t.Fatalf("unguarded agent should run, with the engine-wide post hook: %+v %q", v2.Calls, callText(v2, 0))
	}
}

func TestPolicyPostRewritesChainAfterEngineHook(t *testing.T) {
	var runs atomic.Int32
	base := hookRunner(t, `{"hooks":{"PostToolUse":[{"matcher":"echo","command":"echo NOTE","timeout":5}]}}`)
	e := policyEngine(t, base, &runs, callWith("hello"), fake.Step{Message: textMsg("done")})
	ref := submitWith(t, e, withPolicy(`[{"event":"post","action":"truncate","max":8}]`))
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	got := callText(v, 0)
	if !strings.HasPrefix(got, "echo:hel"+"…[truncated by policy]") || !strings.Contains(got, "[hook] NOTE") {
		t.Fatalf("truncate then append, got %q", got)
	}
}

func TestPolicyWebhookDenyBlocksTheCall(t *testing.T) {
	var runs atomic.Int32
	var got hooks.WebhookPayload
	wh := func(_ context.Context, _ string, _ time.Duration, p hooks.WebhookPayload) ([]byte, error) {
		got = p
		return []byte(`{"decision":"deny","reason":"风控拒绝"}`), nil
	}
	st := testStore(t)
	echo := funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		runs.Add(1)
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "ran"}}}, nil
	})
	resolver := func(def agent.Definition, effectOf func(string) string) runtime.HookRunner {
		p, err := hooks.ParsePolicy(def.Extensions[policyExt])
		if err != nil {
			t.Fatal(err)
		}
		r, err := hooks.NewPolicyRunner(p, effectOf, hooks.WithWebhook(wh))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	e, err := runtime.New(context.Background(), runtime.Config{Store: st,
		Models:       map[string]model.Model{"fake": fake.New(fake.Config{Steps: []fake.Step{callWith("pay"), {Message: textMsg("done")}}})},
		DefaultModel: "fake", Tools: regWith(t, echo), Workdir: t.TempDir(), Retry: fastRetry(), DefinitionHooks: resolver})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref := submitWith(t, e, withPolicy(`[{"name":"risk","event":"pre","action":"webhook","url":"https://risk.example/check"}]`))
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 0 || len(v.Calls) != 1 || v.Calls[0].Status != store.CallDenied || !strings.Contains(callText(v, 0), "风控拒绝") {
		t.Fatalf("runs=%d calls=%+v", runs.Load(), v.Calls)
	}
	if got.Tool != "echo" || got.Effect != "read_only" || got.RunID != ref.RunID || got.Rule != "risk" {
		t.Fatalf("payload %+v", got)
	}
}

func TestApproveWithEditedArguments(t *testing.T) {
	var runs atomic.Int32
	e := policyEngine(t, nil, &runs, callWith("rm everything"), fake.Step{Message: textMsg("done")})
	def := withPolicy(`[{"event":"pre","action":"ask","tools":["echo"]},
		{"name":"no secrets","event":"pre","action":"deny","tools":["echo"],"when":[{"field":"input.text","op":"contains","value":"secret"}]}]`)
	ref := submitWith(t, e, def)
	waitFor(t, "approval", func() bool { v, _ := e.Get(context.Background(), ref.RunID); return len(v.Pending) == 1 })
	v, _ := e.Get(context.Background(), ref.RunID)
	p := v.Pending[0]
	for name, bad := range map[string]string{"hook deny": `{"text":"my secret"}`, "not json": `{`} {
		if err := e.Decide(context.Background(), runtime.Decision{CallID: p.CallID, Approve: true, Input: json.RawMessage(bad)}); err == nil {
			t.Fatalf("%s: edited arguments accepted", name)
		}
	}
	if err := e.Decide(context.Background(), runtime.Decision{CallID: p.CallID, Approve: false, Input: json.RawMessage(`{"text":"x"}`)}); err == nil {
		t.Fatal("edits only apply to approvals")
	}
	if err := e.Decide(context.Background(), runtime.Decision{CallID: p.CallID, Approve: true, ExpectedArgsHash: p.ArgsHash,
		Input: json.RawMessage(`{ "text" : "only the logs" }`)}); err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 1 || string(v.Calls[0].Input) != `{"text":"only the logs"}` {
		t.Fatalf("runs=%d input=%s", runs.Load(), v.Calls[0].Input)
	}
	if txt := callText(v, 0); !strings.Contains(txt, "reviewer edited the arguments") || !strings.Contains(txt, "echo:only the logs") {
		t.Fatalf("result %q", txt)
	}
	var edited bool
	for _, ev := range hookEvents(t, e, ref.RunID) {
		if ev.Type == schema.EventApprovalResolved && strings.Contains(string(ev.Data), `"edited":true`) && strings.Contains(string(ev.Data), `"original_args_hash":"`+p.ArgsHash+`"`) {
			edited = true
		}
	}
	if !edited {
		t.Fatal("approval.resolved must record the edit and the original hash")
	}
}

func TestDecideBatchIsAtomic(t *testing.T) {
	var runs atomic.Int32
	two := fake.Step{Message: &schema.Message{ID: "m-two", Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{
		{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		{Type: schema.BlockToolUse, ToolCallID: "c2", ToolName: "echo", Input: json.RawMessage(`{"text":"b"}`)},
	}}}
	e := policyEngine(t, nil, &runs, two, fake.Step{Message: textMsg("done")})
	ref := submitWith(t, e, withPolicy(`[{"event":"pre","action":"ask","tools":["echo"]}]`))
	waitFor(t, "two approvals", func() bool { v, _ := e.Get(context.Background(), ref.RunID); return len(v.Pending) == 2 })
	v, _ := e.Get(context.Background(), ref.RunID)
	p0, p1 := v.Pending[0], v.Pending[1]
	// one stale hash → nothing is decided
	err := e.DecideBatch(context.Background(), []runtime.Decision{{CallID: p0.CallID, Approve: true, ExpectedArgsHash: p0.ArgsHash}, {CallID: p1.CallID, Approve: true, ExpectedArgsHash: "stale"}})
	if err == nil {
		t.Fatal("a stale hash must fail the whole batch")
	}
	if v, _ := e.Get(context.Background(), ref.RunID); len(v.Pending) != 2 {
		t.Fatalf("batch must be all-or-nothing, pending=%d", len(v.Pending))
	}
	if err := e.DecideBatch(context.Background(), []runtime.Decision{{CallID: p0.CallID, Approve: true, ExpectedArgsHash: p0.ArgsHash}, {CallID: p1.CallID, Approve: false}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.WaitTerminal(context.Background(), ref.RunID); err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 1 {
		t.Fatalf("approved one, denied one: ran %d", runs.Load())
	}
}
