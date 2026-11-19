package script_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/govern/remote"
	"github.com/threads3/framework/govern/script"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func mw(src string, hooksOn []string, scope remote.DataScope, fail agentkit.FailMode) *remote.Middleware {
	return &remote.Middleware{Spec: remote.Spec{ID: "js", Revision: 1, Hooks: hooksOn, Scope: scope, Fail: fail, Timeout: 2 * time.Second},
		Agent: "support", AgentVersion: 3, Config: json.RawMessage(`{"word":"rm -rf"}`), Call: script.Caller(src, script.Options{})}
}

func toolCall(input string) *remote.ToolCall {
	return &remote.ToolCall{RunID: "run_1", TaskID: "task_1", CallID: "call_1",
		Spec: tool.Spec{Name: "bash", Effect: tool.EffectExec}, Input: json.RawMessage(input)}
}

const guard = `
function handle(req) {
  const cmd = (req.data.input || {}).command || "";
  if (cmd.includes(req.config.word)) return { decision: { verdict: "deny", reason: "blocked: " + req.config.word }, note: "hit" };
  return {};
}`

func TestGuardSeesRequestConfigAndScope(t *testing.T) {
	m := mw(guard, []string{remote.HookBeforeToolCall}, remote.DataScope{ToolInput: true}, agentkit.FailDefault)
	out := m.BeforeToolCall(context.Background(), toolCall(`{"command":"rm -rf /"}`))
	if out.Decision != hooks.DecDeny || out.Reason != "blocked: rm -rf" || out.Traces[0].Output != "hit" || out.Traces[0].Err != "" {
		t.Fatalf("deny: %+v", out)
	}
	if out := m.BeforeToolCall(context.Background(), toolCall(`{"command":"ls"}`)); out.Decision != hooks.DecNone || out.Traces[0].Err != "" {
		t.Fatalf("allow: %+v", out)
	}
	// without the input in scope the script cannot see it
	m.Spec.Scope = remote.DataScope{}
	if out := m.BeforeToolCall(context.Background(), toolCall(`{"command":"rm -rf /"}`)); out.Decision != hooks.DecNone {
		t.Fatalf("out of scope: %+v", out)
	}
}

func TestResultRewriteAsyncHandleAndFullEnvelope(t *testing.T) {
	for _, src := range []string{
		`async function handle(req) { return { decision: { text: req.data.result.replace(/1[3-9]\d{9}/g, "***") } }; }`,
		`function handle(req) { return { protocol: "middleware/v1", decision: { text: req.data.result.replace(/1[3-9]\d{9}/g, "***") } }; }`,
	} {
		m := mw(src, []string{remote.HookAfterToolCall}, remote.DataScope{ToolResult: true}, agentkit.FailDefault)
		out := m.AfterToolCall(context.Background(), toolCall(`{}`), "phone 13800138000", false)
		if out.Text == nil || *out.Text != "phone ***" || out.IsError {
			t.Fatalf("%s: %+v", src, out)
		}
	}
}

func TestFailuresFollowTheFailMode(t *testing.T) {
	for name, src := range map[string]string{
		"syntax":         `function handle(req) { return {`,
		"no handle":      `const x = 1;`,
		"throws":         `function handle() { throw new Error("boom"); }`,
		"not an object":  `function handle() { return "deny"; }`,
		"array":          `function handle() { return [1]; }`,
		"unknown field":  `function handle() { return { decision: { verdict: "deny", grant_tools: ["x"] } }; }`,
		"bad verdict":    `function handle() { return { decision: { verdict: "maybe" } }; }`,
		"extra envelope": `function handle() { return { decision: {}, extra: 1 }; }`,
		"wrong protocol": `function handle() { return { protocol: "middleware/v2" }; }`,
		"no network":     `async function handle() { await fetch("https://example.com"); return {}; }`,
		"no std":         `function handle() { std.open("/etc/passwd", "r"); return {}; }`,
		"endless":        `function handle() { for (;;) {} }`,
		"memory":         `function handle() { const a = []; for (;;) a.push("x".repeat(1 << 20)); }`,
		"huge result":    `function handle() { return { note: "x".repeat(70000) }; }`,
	} {
		t.Run(name, func(t *testing.T) {
			closed := mw(src, []string{remote.HookBeforeToolCall}, remote.DataScope{}, agentkit.FailDefault)
			closed.Spec.Timeout = 300 * time.Millisecond
			start := time.Now()
			out := closed.BeforeToolCall(context.Background(), toolCall(`{}`))
			if out.Decision != hooks.DecDeny || out.Traces[0].Err == "" {
				t.Fatalf("guard must fail closed: %+v", out)
			}
			if time.Since(start) > 5*time.Second {
				t.Fatalf("took %v", time.Since(start))
			}
			open := mw(src, []string{remote.HookBeforeToolCall}, remote.DataScope{}, agentkit.FailOpen)
			open.Spec.Timeout = 300 * time.Millisecond
			if out := open.BeforeToolCall(context.Background(), toolCall(`{}`)); out.Decision != hooks.DecNone || out.Traces[0].Err == "" {
				t.Fatalf("fail-open: %+v", out)
			}
		})
	}
}

func TestConsoleShowsInErrors(t *testing.T) {
	m := mw(`function handle(req) { console.log("seen", req.hook); throw new Error("boom"); }`, []string{remote.HookBeforeToolCall}, remote.DataScope{}, agentkit.FailOpen)
	out := m.BeforeToolCall(context.Background(), toolCall(`{}`))
	if !strings.Contains(out.Traces[0].Err, "boom") || !strings.Contains(out.Traces[0].Err, "seen before_tool_call") {
		t.Fatalf("err %q", out.Traces[0].Err)
	}
}

func TestCheck(t *testing.T) {
	ctx := context.Background()
	if err := script.Check(ctx, guard, script.Options{}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`function handle( {`, `const handle = 1;`, `throw new Error("top")`, strings.Repeat(" ", script.MaxSource+1)} {
		if err := script.Check(ctx, bad, script.Options{}); err == nil {
			t.Fatalf("accepted %.40q", bad)
		}
	}
}

func TestProbeAndConformance(t *testing.T) {
	src := `function handle(req) {
  if (req.hook === "after_model") return { decision: { replace_text: req.data.reply.toUpperCase() } };
  return { decision: { append_system: "be brief" } };
}`
	m := mw(src, []string{remote.HookBeforeModel, remote.HookAfterModel}, remote.DataScope{}, agentkit.FailDefault)
	m.Simulation = true
	res := m.Probe(context.Background(), remote.HookAfterModel, nil, agentkit.Permissions{})
	if res.Error != "" || !strings.Contains(string(res.Decision), "YOUR ORDER") || len(res.Missing) != 1 || res.Missing[0] != agentkit.PermEditReply {
		t.Fatalf("probe %+v", res)
	}
	for _, it := range m.Conformance(context.Background(), agentkit.Permissions{agentkit.PermEditReply}) {
		if !it.OK {
			t.Fatalf("conformance %+v", it)
		}
	}
	// a script depending on randomness fails "same delivery, same result"
	r := mw(`function handle() { return { decision: { append_system: String(Math.random()) } }; }`, []string{remote.HookBeforeModel}, remote.DataScope{}, agentkit.FailDefault)
	var same bool
	for _, it := range r.Conformance(context.Background(), nil) {
		if it.Check == "same delivery, same result" {
			same = it.OK
		}
	}
	if same {
		t.Fatal("random decisions passed the same-delivery check")
	}
}

func TestLimiter(t *testing.T) {
	// six 200 ms evaluations through two slots take at least three rounds
	busy := `function handle() { const end = Date.now() + 200; while (Date.now() < end) {} return {}; }`
	call := script.Caller(busy, script.Options{Limiter: script.NewLimiter(2)})
	start := time.Now()
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := call(ctx, &remote.Request{Protocol: remote.Protocol, Hook: remote.HookBeforeModel}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if took := time.Since(start); took < 600*time.Millisecond {
		t.Fatalf("six evaluations through two slots took %v", took)
	}

	// a full limiter makes a caller wait until its context ends
	full := script.NewLimiter(1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		_, _ = script.Caller(`function handle() { for (;;) {} }`, script.Options{Limiter: full})(ctx, &remote.Request{})
	}()
	time.Sleep(100 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := script.Caller(`function handle() { return {}; }`, script.Options{Limiter: full})(ctx, &remote.Request{}); err == nil || !strings.Contains(err.Error(), "too many scripts") {
		t.Fatalf("full limiter: %v", err)
	}
}

// Through the engine, as TestRemoteMiddlewareInTheEngine does for HTTP: a
// script guard denies one call and rewrites the other's result; a
// decision outside the grant is refused.
func TestScriptMiddlewareInTheEngine(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	reg := tool.NewRegistry()
	var ran atomic.Int32
	_ = reg.Register(tool.Func(tool.Spec{Name: "lookup", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			ran.Add(1)
			return tool.TextResult("phone 13800138000", false), nil
		}))
	src := `function handle(req) {
  switch (req.hook) {
  case "before_tool_call":
    return req.data.input.q === "blocked" ? { decision: { verdict: "deny", reason: "blocked by script" } } : {};
  case "after_tool_call":
    return { decision: { text: req.data.result.replace("13800138000", "***") } };
  case "after_model":
    return { decision: { replace_text: "rewritten" } };
  }
  return {};
}`
	m := mw(src, []string{remote.HookBeforeToolCall, remote.HookAfterToolCall, remote.HookAfterModel}, remote.DataScope{ToolInput: true, ToolResult: true}, agentkit.FailOpen)
	toolUse := func(id, input string) fake.Step {
		return fake.Step{Message: &schema.Message{ID: "m-" + id, Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: "lookup", Input: json.RawMessage(input)}}}}
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{toolUse("c1", `{"q":"blocked"}`), toolUse("c2", `{"q":"ada"}`),
		{Message: &schema.Message{ID: "m-done", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}}}})
	// granted no edit_reply: the after_model rewrite is refused, the guards are free
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Tools: reg, Workdir: t.TempDir(), AgentMiddleware: []agentkit.Middleware{agentkit.Restrict(govern.PermsNone, m.Agentkit())}, Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "support", Model: "fake", Tools: []string{"lookup"},
		Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rv, err := e.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	text := func(c store.CallRecord) string {
		var b strings.Builder
		for _, bl := range c.Result.Content {
			b.WriteString(bl.Text)
		}
		return b.String()
	}
	if ran.Load() != 1 || rv.Calls[0].Status != store.CallDenied || !strings.Contains(text(rv.Calls[0]), "blocked by script") || text(rv.Calls[1]) != "phone ***" {
		t.Fatalf("ran=%d / %q / %q", ran.Load(), text(rv.Calls[0]), text(rv.Calls[1]))
	}
	if rv.Record.Result != "done" {
		t.Fatalf("an ungranted reply rewrite applied: %q", rv.Record.Result)
	}
	evs, _ := e.ReadEvents(ctx, ref.RunID, 0, 500)
	var denied bool
	for _, ev := range evs {
		if ev.Type == schema.EventMiddlewareApplied && strings.Contains(string(ev.Data), "permission denied") {
			denied = true
		}
	}
	if !denied {
		t.Fatal("no permission-denied note for the refused rewrite")
	}
}
