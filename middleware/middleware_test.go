package middleware_test

import (
	"context"
	"encoding/json"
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

func toolUse(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{ID: "m-" + id, Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func text(s string) fake.Step {
	return fake.Step{Message: &schema.Message{ID: "m-" + s, Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

type env struct {
	e  *runtime.Engine
	fm *fake.Model
}

func newEnv(t *testing.T, mws []runtime.Middleware, tools []tool.Tool, steps ...fake.Step) env {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	reg := tool.NewRegistry()
	for _, tl := range tools {
		if err := reg.Register(tl); err != nil {
			t.Fatal(err)
		}
	}
	fm := fake.New(fake.Config{Steps: steps})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Tools: reg, Workdir: t.TempDir(), Middleware: mws, Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return env{e, fm}
}

func (v env) run(t *testing.T, tools ...string) runtime.RunView {
	t.Helper()
	ref, err := v.e.Submit(context.Background(), runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Instructions: "SYS", Model: "fake",
		Tools: tools, Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rv, err := v.e.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	return rv
}

func callText(c store.CallRecord) string {
	if c.Result == nil {
		return ""
	}
	var b strings.Builder
	for _, bl := range c.Result.Content {
		b.WriteString(bl.Text)
	}
	return b.String()
}

func notes(t *testing.T, e *runtime.Engine, runID string) []string {
	evs, _ := e.ReadEvents(context.Background(), runID, 0, 500)
	var out []string
	for _, ev := range evs {
		if ev.Type == schema.EventMiddlewareApplied {
			out = append(out, string(ev.Data))
		}
	}
	return out
}

func counter(name string, effect tool.Effect, runs *atomic.Int32, fail func(n int32) bool) tool.Tool {
	return tool.Func(tool.Spec{Name: name, Version: "1", Effect: effect, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			n := runs.Add(1)
			if fail != nil && fail(n) {
				return tool.TextResult("upstream timed out", true), nil
			}
			return tool.TextResult("ok "+name, false), nil
		})
}

func TestToolLimitBlocksOverTheLimitWithoutExecuting(t *testing.T) {
	var runs atomic.Int32
	v := newEnv(t, []runtime.Middleware{middleware.ToolLimit{PerRun: map[string]int{"search": 2}}},
		[]tool.Tool{counter("search", tool.EffectReadOnly, &runs, nil)},
		toolUse("c1", "search", `{}`), toolUse("c2", "search", `{}`), toolUse("c3", "search", `{}`), text("done"))
	rv := v.run(t, "search")
	if runs.Load() != 2 || len(rv.Calls) != 3 || !strings.Contains(callText(rv.Calls[2]), "at most 2 times in this run") || !rv.Calls[2].Result.IsError {
		t.Fatalf("runs=%d calls=%+v", runs.Load(), rv.Calls)
	}
	if n := notes(t, v.e, rv.Record.ID); len(n) != 1 || !strings.Contains(n[0], `"middleware":"tool_limit"`) {
		t.Fatalf("notes %v", n)
	}
}

func TestToolLimitPerTaskAndGlobs(t *testing.T) {
	var a, b atomic.Int32
	v := newEnv(t, []runtime.Middleware{middleware.ToolLimit{PerTask: map[string]int{"api__*": 1, "*": 5}}},
		[]tool.Tool{counter("api__x", tool.EffectReadOnly, &a, nil), counter("api__y", tool.EffectReadOnly, &b, nil)},
		toolUse("c1", "api__x", `{}`), toolUse("c2", "api__y", `{}`), text("done"))
	v.run(t, "api__x", "api__y")
	if a.Load() != 1 || b.Load() != 0 {
		t.Fatalf("glob limit shared across matching tools: x=%d y=%d", a.Load(), b.Load())
	}
}

func TestToolRetryRetriesTransientReadOnlyFailures(t *testing.T) {
	var runs, writes atomic.Int32
	v := newEnv(t, []runtime.Middleware{middleware.ToolLimit{PerRun: map[string]int{"*": 100}}, middleware.ToolRetry{Backoff: time.Millisecond}},
		[]tool.Tool{counter("fetch", tool.EffectReadOnly, &runs, func(n int32) bool { return n < 3 }),
			counter("send", tool.EffectExternalWrite, &writes, func(int32) bool { return true })},
		toolUse("c1", "fetch", `{}`), toolUse("c2", "send", `{}`), text("done"))
	rv := v.run(t, "fetch", "send")
	if runs.Load() != 3 || rv.Calls[0].Result.IsError || callText(rv.Calls[0]) != "ok fetch" {
		t.Fatalf("fetch runs=%d %+v", runs.Load(), rv.Calls[0])
	}
	if writes.Load() != 1 {
		t.Fatalf("a write must never be retried implicitly (ran %d)", writes.Load())
	}
	if n := notes(t, v.e, rv.Record.ID); len(n) != 1 || !strings.Contains(n[0], "retried 2 time(s)") {
		t.Fatalf("notes %v", n)
	}
}

func TestClearToolResultsEditsTheRequestNotTheHistory(t *testing.T) {
	var runs atomic.Int32
	big := tool.Func(tool.Spec{Name: "dump", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			runs.Add(1)
			return tool.TextResult(strings.Repeat("x", 12000), false), nil
		})
	v := newEnv(t, []runtime.Middleware{middleware.ClearToolResults{Trigger: 2000, Keep: 1}}, []tool.Tool{big},
		toolUse("c1", "dump", `{}`), toolUse("c2", "dump", `{}`), toolUse("c3", "dump", `{}`), text("done"))
	rv := v.run(t, "dump")
	reqs := v.fm.Requests()
	last := reqs[len(reqs)-1]
	var cleared, kept int
	for _, m := range last.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult {
				if strings.Contains(b.Content[0].Text, "earlier tool output cleared") {
					cleared++
				} else {
					kept++
				}
			}
		}
	}
	if cleared != 2 || kept != 1 {
		t.Fatalf("cleared=%d kept=%d", cleared, kept)
	}
	for _, c := range rv.Calls {
		if len(callText(c)) != 12000 && !strings.HasPrefix(callText(c), "blob:") && c.Result.Content[0].Text == "" {
			t.Fatalf("stored result changed: %q", callText(c)[:40])
		}
	}
	msgs := rv.Messages
	for _, m := range msgs {
		for _, b := range m.Message.Content {
			if b.Type == schema.BlockToolResult && len(b.Content) > 0 && strings.Contains(b.Content[0].Text, "earlier tool output cleared") {
				t.Fatal("the stored history must keep every tool result")
			}
		}
	}
}

// order: preparers first→last, model wrappers nest (first = outermost), and a
// wrapper may swap the request it passes down.
type trace struct {
	name string
	log  *[]string
}

func (t trace) Name() string { return t.name }
func (t trace) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	*t.log = append(*t.log, "prepare:"+t.name)
	c.Request.System += "|" + t.name
	return nil
}
func (t trace) WrapModelCall(ctx context.Context, c *runtime.ModelCall, next runtime.ModelNext) (*schema.Message, error) {
	*t.log = append(*t.log, "enter:"+t.name)
	m, err := next(ctx, c.Request)
	*t.log = append(*t.log, "exit:"+t.name)
	return m, err
}

func TestOrderingAndDynamicPrompt(t *testing.T) {
	var log []string
	dp := middleware.DynamicPrompt{Func: func(c *runtime.ModelCall) string { return "TURN " + string(rune('0'+c.Turn)) }}
	v := newEnv(t, []runtime.Middleware{trace{"a", &log}, trace{"b", &log}, dp}, nil, text("hi"))
	v.run(t)
	want := "prepare:a prepare:b enter:a enter:b exit:b exit:a"
	if strings.Join(log, " ") != want {
		t.Fatalf("order %v", log)
	}
	if sys := v.fm.Requests()[0].System; !strings.HasSuffix(sys, "|a|b\n\nTURN 1") || !strings.HasPrefix(sys, "SYS") {
		t.Fatalf("system %q", sys)
	}
}

func TestToolSelectorKeepsRelevantTools(t *testing.T) {
	var tools []tool.Tool
	var names []string
	var runs atomic.Int32
	for _, n := range []string{"weather", "calendar", "email", "crm", "search", "files"} {
		tools = append(tools, counter(n, tool.EffectReadOnly, &runs, nil))
		names = append(names, n)
	}
	sel := fake.New(fake.Config{Steps: []fake.Step{text(`["weather","calendar"]`)}})
	v := newEnv(t, []runtime.Middleware{middleware.NewToolSelector(sel, 3, 2, []string{"files"})}, tools, text("sunny"))
	rv := v.run(t, names...)
	var got []string
	for _, td := range v.fm.Requests()[0].Tools {
		got = append(got, td.Name)
	}
	if strings.Join(got, ",") != "calendar,files,weather" {
		t.Fatalf("tools %v", got)
	}
	if n := notes(t, v.e, rv.Record.ID); len(n) != 1 || !strings.Contains(n[0], "kept 3 of 6 tools") {
		t.Fatalf("notes %v", n)
	}
}

func TestConfigParseValidateBuild(t *testing.T) {
	c, err := govern.Parse([]byte(`{"tool_limit":{"per_run":{"web_fetch":5}},"tool_retry":{"max_retries":2},"clear_tool_results":{"trigger":50000,"keep":3}}`))
	if err != nil || len(c.Build(govern.BuildEnv{})) != 3 {
		t.Fatalf("%v %d", err, len(c.Build(govern.BuildEnv{})))
	}
	for _, bad := range []string{`{"x":1}`, `{"tool_limit":{"per_run":{"a":0}}}`, `{"tool_retry":{"max_retries":9}}`, `{"clear_tool_results":{"trigger":10}}`, `{"tool_limit":{"per_run":{"[":1}}}`} {
		if _, err := govern.Parse([]byte(bad)); err == nil {
			t.Fatalf("%s accepted", bad)
		}
	}
}

// a stateful middleware: counts the turns of the whole conversation and
// ends the run (without a model call) once the conversation used 2.
type turnBudget struct{}

func (turnBudget) Name() string { return "turn_budget" }
func (turnBudget) UsesState()   {}
func (turnBudget) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	var n int
	c.State.Get("turn_budget", "turns", &n)
	if n >= 2 {
		c.Finish("turn_budget", "本次会话的模型调用额度已用完。")
		return nil
	}
	return c.State.Set("turn_budget", "turns", n+1)
}

func TestStateSpansRunsAndFinishEndsTheRun(t *testing.T) {
	v := newEnv(t, []runtime.Middleware{turnBudget{}}, nil, text("one"), text("two"), text("never"))
	def := agent.Definition{Name: "a", Instructions: "SYS", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ctx := context.Background()
	var task string
	answers := []string{}
	for i := 0; i < 3; i++ {
		ref, err := v.e.Submit(ctx, runtime.SubmitRequest{TaskID: task, Definition: def, Input: runtime.TextInput("hi")})
		if err != nil {
			t.Fatal(err)
		}
		task = ref.TaskID
		rv, err := v.e.WaitTerminal(ctx, ref.RunID)
		if err != nil {
			t.Fatal(err)
		}
		last := rv.Messages[len(rv.Messages)-1].Message
		answers = append(answers, last.Content[0].Text)
	}
	if strings.Join(answers, "|") != "one|two|本次会话的模型调用额度已用完。" {
		t.Fatalf("answers %v", answers)
	}
	if n := len(v.fm.Requests()); n != 2 {
		t.Fatalf("the model must not be called once the budget ended the run (calls=%d)", n)
	}
}

func TestModelLimitFromConfig(t *testing.T) {
	c, err := govern.Parse([]byte(`{"model_limit":{"per_task":1,"message":"额度用完"}}`))
	if err != nil {
		t.Fatal(err)
	}
	v := newEnv(t, c.Build(govern.BuildEnv{}), nil, text("one"), text("never"))
	def := agent.Definition{Name: "a", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, _ := v.e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	_, _ = v.e.WaitTerminal(context.Background(), ref.RunID)
	ref2, _ := v.e.Submit(context.Background(), runtime.SubmitRequest{TaskID: ref.TaskID, Definition: def, Input: runtime.TextInput("again")})
	rv, _ := v.e.WaitTerminal(context.Background(), ref2.RunID)
	if got := rv.Messages[len(rv.Messages)-1].Message.Content[0].Text; got != "额度用完" || len(v.fm.Requests()) != 1 {
		t.Fatalf("got %q calls=%d", got, len(v.fm.Requests()))
	}
	if _, err := govern.Parse([]byte(`{"model_limit":{"per_task":0}}`)); err == nil {
		t.Fatal("per_task 0 accepted")
	}
}

// every LangChain-style hook in one middleware
type allHooks struct {
	log *[]string
}

func (allHooks) Name() string { return "all" }
func (a allHooks) BeforeAgent(ctx context.Context, c *runtime.ModelCall) error {
	*a.log = append(*a.log, "before_agent")
	return nil
}
func (a allHooks) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	*a.log = append(*a.log, "before_model")
	return nil
}
func (a allHooks) AfterModel(ctx context.Context, c *runtime.ModelCall, msg *schema.Message) error {
	*a.log = append(*a.log, "after_model")
	for i, b := range msg.Content {
		if b.Type == schema.BlockText {
			msg.Content[i].Text = strings.ReplaceAll(b.Text, "PASSWORD", "***")
		}
	}
	return nil
}
func (a allHooks) AfterAgent(ctx context.Context, r runtime.AgentResult) error {
	*a.log = append(*a.log, "after_agent:"+r.Status)
	return nil
}
func (a allHooks) BeforeToolCall(ctx context.Context, c *runtime.ToolCall) hooks.PreOutcome {
	*a.log = append(*a.log, "before_tool_call:"+c.Spec.Name)
	if strings.Contains(string(c.Input), "rm") {
		return hooks.PreOutcome{Decision: hooks.DecDeny, Reason: "no rm"}
	}
	return hooks.PreOutcome{}
}
func (a allHooks) AfterToolCall(ctx context.Context, c *runtime.ToolCall, text string, isErr bool) hooks.PostOutcome {
	*a.log = append(*a.log, "after_tool_call")
	t := strings.ToUpper(text)
	return hooks.PostOutcome{Text: &t}
}

func TestAllLangChainHooks(t *testing.T) {
	var log []string
	var runs atomic.Int32
	v := newEnv(t, []runtime.Middleware{allHooks{&log}}, []tool.Tool{counter("sh", tool.EffectReadOnly, &runs, nil)},
		toolUse("c1", "sh", `{"cmd":"rm x"}`), toolUse("c2", "sh", `{"cmd":"ls"}`), text("the PASSWORD is safe"))
	rv := v.run(t, "sh")
	time.Sleep(100 * time.Millisecond) // after_agent runs post-commit
	got := strings.Join(log, " ")
	want := "before_agent before_model after_model before_tool_call:sh before_model after_model before_tool_call:sh after_tool_call before_model after_model after_agent:succeeded"
	if got != want {
		t.Fatalf("hooks:\n got %s\nwant %s", got, want)
	}
	if runs.Load() != 1 || !strings.Contains(callText(rv.Calls[0]), "no rm") || callText(rv.Calls[1]) != "OK SH" {
		t.Fatalf("calls %+v", rv.Calls)
	}
	last := rv.Messages[len(rv.Messages)-1].Message.Content[0].Text
	if last != "the *** is safe" || rv.Record.Result != "the *** is safe" {
		t.Fatalf("after_model edit must be persisted: %q / %q", last, rv.Record.Result)
	}
}

func TestGuardFromDeclarativePolicy(t *testing.T) {
	g, err := middleware.NewGuard("no secrets", hooks.Policy{Rules: []hooks.Rule{
		{Event: "pre", Action: "deny", When: []hooks.Cond{{Field: "input.q", Op: "contains", Value: "secret"}}, Message: "blocked"},
		{Event: "post", Action: "redact", Pattern: `\d{11}`},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var runs atomic.Int32
	phone := tool.Func(tool.Spec{Name: "lookup", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			runs.Add(1)
			return tool.TextResult("tel 13800138000", false), nil
		})
	v := newEnv(t, []runtime.Middleware{g}, []tool.Tool{phone}, toolUse("c1", "lookup", `{"q":"secret"}`), toolUse("c2", "lookup", `{"q":"bob"}`), text("done"))
	rv := v.run(t, "lookup")
	if runs.Load() != 1 || !strings.Contains(callText(rv.Calls[0]), "blocked") || !strings.Contains(callText(rv.Calls[1]), "tel ***") {
		t.Fatalf("calls %+v", rv.Calls)
	}
}

func TestNodeStrategies(t *testing.T) {
	var notified []runtime.AgentResult
	cfg, err := govern.Parse([]byte(`{"keyword_reply":{"rules":[{"pattern":"营业时间","reply":"每天 9:00–18:00"}]},
		"reply_redact":{"rules":[{"pattern":"1[3-9]\\d{9}"}]},"run_notify":{"url":"https://hooks.example/done"}}`))
	if err != nil {
		t.Fatal(err)
	}
	mws := cfg.Build(govern.BuildEnv{Notify: func(ctx context.Context, url string, r runtime.AgentResult) error {
		notified = append(notified, r)
		return nil
	}})
	v := newEnv(t, mws, nil, text("call 13800138000"))
	def := agent.Definition{Name: "a", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}}
	for _, q := range []string{"你们营业时间是？", "联系方式"} {
		ref, _ := v.e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput(q)})
		rv, _ := v.e.WaitTerminal(context.Background(), ref.RunID)
		t.Logf("%s → %s", q, rv.Record.Result)
		if q == "你们营业时间是？" && (rv.Record.Result != "每天 9:00–18:00" || len(v.fm.Requests()) != 0) {
			t.Fatalf("keyword reply: %q calls=%d", rv.Record.Result, len(v.fm.Requests()))
		}
		if q == "联系方式" && rv.Record.Result != "call ***" {
			t.Fatalf("redact: %q", rv.Record.Result)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if len(notified) != 2 || notified[0].Status != "succeeded" {
		t.Fatalf("notified %+v", notified)
	}
	for _, bad := range []string{`{"keyword_reply":{"rules":[]}}`, `{"reply_redact":{"rules":[{"pattern":"("}]}}`, `{"run_notify":{"url":"ftp://x"}}`} {
		if _, err := govern.Parse([]byte(bad)); err == nil {
			t.Fatalf("%s accepted", bad)
		}
	}
}

func TestReplyCheckSendsTheReplyBack(t *testing.T) {
	cfg, err := govern.Parse([]byte(`{"reply_check":{"rules":[{"pattern":"抱歉","must":"not_match","feedback":"不要道歉，直接回答。"}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	v := newEnv(t, cfg.Build(govern.BuildEnv{}), nil, text("抱歉，我不能"), text("答案是 42"))
	rv := v.run(t)
	if rv.Record.Result != "答案是 42" || len(v.fm.Requests()) != 2 {
		t.Fatalf("result %q calls %d", rv.Record.Result, len(v.fm.Requests()))
	}
	second := v.fm.Requests()[1].Messages
	if last := second[len(second)-1].Content[0].Text; !strings.Contains(last, "不要道歉") {
		t.Fatalf("feedback %q", last)
	}
	for _, m := range rv.Messages {
		if m.Message.Role == schema.RoleAssistant && strings.Contains(m.Message.Content[0].Text, "抱歉") {
			t.Fatal("the rejected reply must not be persisted")
		}
	}
	// bounded: a model that never complies stops after two retries
	v2 := newEnv(t, cfg.Build(govern.BuildEnv{}), nil, text("抱歉1"), text("抱歉2"), text("抱歉3"), text("never"))
	rv2 := v2.run(t)
	if rv2.Record.Result != "抱歉3" || len(v2.fm.Requests()) != 3 {
		t.Fatalf("result %q calls %d", rv2.Record.Result, len(v2.fm.Requests()))
	}
}

func TestRubricGraderIteratesUntilSatisfied(t *testing.T) {
	grader := fake.New(fake.Config{Steps: []fake.Step{
		text(`{"result":"needs_revision","explanation":"missing source","criteria":[{"name":"标注数据来源","passed":false,"gap":"未注明数据出处"}]}`),
		text(`{"result":"satisfied","explanation":"ok","criteria":[{"name":"标注数据来源","passed":true}]}`),
	}})
	rb := &middleware.Rubric{Criteria: []string{"标注数据来源"}, Grader: grader}
	v := newEnv(t, []runtime.Middleware{rb}, nil, text("GDP 增长 5%"), text("GDP 增长 5%（来源：统计局 2025 公报）"))
	rv := v.run(t)
	if !strings.Contains(rv.Record.Result, "统计局") || len(v.fm.Requests()) != 2 {
		t.Fatalf("result %q model calls %d", rv.Record.Result, len(v.fm.Requests()))
	}
	second := v.fm.Requests()[1].Messages
	if last := second[len(second)-1].Content[0].Text; !strings.Contains(last, "未注明数据出处") {
		t.Fatalf("expected gap feedback in retry request, got %q", last)
	}
}

func TestTruncateArgsAndHeadTailPreview(t *testing.T) {
	var runs atomic.Int32
	write := tool.Func(tool.Spec{Name: "write", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			runs.Add(1)
			var lines []string
			for i := 1; i <= 20; i++ {
				lines = append(lines, "line-"+string(rune('A'+i-1))+"-"+strings.Repeat("y", 400))
			}
			return tool.TextResult(strings.Join(lines, "\n"), false), nil
		})
	bigArg := `{"content":"` + strings.Repeat("Z", 3000) + `"}`
	mws := []runtime.Middleware{
		middleware.TruncateArgs{Trigger: 500, Keep: 2, MaxChars: 200},
		middleware.ClearToolResults{Trigger: 500, Keep: 1, PreviewLines: 2},
	}
	v := newEnv(t, mws, []tool.Tool{write},
		toolUse("c1", "write", bigArg),
		toolUse("c2", "write", `{}`),
		text("done"))
	v.run(t, "write")
	reqs := v.fm.Requests()
	last := reqs[len(reqs)-1]
	var sawTruncArg, sawPreview bool
	for _, m := range last.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolUse && strings.Contains(string(b.Input), "truncated to save context") {
				sawTruncArg = true
			}
			if b.Type == schema.BlockToolResult && len(b.Content) > 0 && strings.Contains(b.Content[0].Text, "lines omitted") && strings.Contains(b.Content[0].Text, "line-A") && strings.Contains(b.Content[0].Text, "line-T") {
				sawPreview = true
			}
		}
	}
	if !sawTruncArg || !sawPreview {
		t.Fatalf("sawTruncArg=%v sawPreview=%v", sawTruncArg, sawPreview)
	}
}

func TestCompactToolBundlesToolPromptAndFoldsHistory(t *testing.T) {
	v := newEnv(t, []runtime.Middleware{middleware.CompactTool{}}, nil,
		toolUse("c1", "compact_conversation", `{"summary":"phase 1 complete: created foo.go"}`),
		text("all done"))
	// Note: we do NOT pass "compact_conversation" in def.Tools — MiddlewareTools provides it automatically!
	rv := v.run(t)
	if rv.Record.Result != "all done" || len(v.fm.Requests()) != 2 {
		t.Fatalf("result=%q reqs=%d", rv.Record.Result, len(v.fm.Requests()))
	}
	if !strings.Contains(v.fm.Requests()[0].System, "compact_conversation") {
		t.Fatalf("SystemPrompt not injected: %q", v.fm.Requests()[0].System)
	}
	second := v.fm.Requests()[1].Messages
	if len(second) != 1 || !strings.Contains(second[0].Content[0].Text, "<conversation_summary>\nphase 1 complete: created foo.go\n</conversation_summary>") {
		t.Fatalf("expected folded summary in second request, got %+v", second)
	}
	// the fold is durable: one history.edited event, the context start
	// moved onto the persisted summary, the original turns still stored
	evs, _ := v.e.ReadEvents(context.Background(), rv.Record.ID, 0, 500)
	var edited []string
	for _, ev := range evs {
		if ev.Type == schema.EventHistoryEdited {
			edited = append(edited, string(ev.Data))
		}
	}
	if len(edited) != 1 || !strings.Contains(edited[0], `"middleware":"compact_tool"`) || rv.Record.ContextStartSeq <= 1 {
		t.Fatalf("edited=%v start=%d", edited, rv.Record.ContextStartSeq)
	}
	var sawOriginal, sawSummary bool
	for _, m := range rv.Messages {
		for _, b := range m.Message.Content {
			sawOriginal = sawOriginal || (b.Type == schema.BlockToolUse && b.ToolName == "compact_conversation")
			sawSummary = sawSummary || (m.Seq == rv.Record.ContextStartSeq && strings.Contains(b.Text, "<conversation_summary>"))
		}
	}
	if !sawOriginal || !sawSummary {
		t.Fatalf("original=%v summary=%v messages=%+v", sawOriginal, sawSummary, rv.Messages)
	}
}

func TestUnsupportedContentReplacesImagesForTextOnlyModel(t *testing.T) {
	v := newEnv(t, []runtime.Middleware{middleware.UnsupportedContent{Enabled: true}}, nil, text("ok"))
	def := agent.Definition{Name: "a", Instructions: "SYS", Model: "fake", Policy: policy.Config{Mode: policy.ModeFullAuto}}
	ref, err := v.e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: def,
		Input: []schema.Block{
			{Type: schema.BlockText, Text: "describe"},
			{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("png")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rv, err := v.e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	sent := v.fm.Requests()[0].Messages[0].Content
	if sent[1].Type != schema.BlockText || !strings.Contains(sent[1].Text, "图片已省略") {
		t.Fatalf("expected image replaced in request, got %+v", sent)
	}
	// Stored history keeps the original image block intact
	if rv.Messages[0].Message.Content[1].Type != schema.BlockImage {
		t.Fatalf("stored history mutated: %+v", rv.Messages[0].Message.Content)
	}
}

func TestFuncMiddlewareAndRegisteredCustomConfig(t *testing.T) {
	type tagCfg struct {
		Suffix string `json:"suffix"`
	}
	govern.RegisterTyped("reply_tag", "回复尾注", "after_model", "在最终回复末尾追加固定尾注", tagCfg{Suffix: " [verified]"}, []string{"自定义扩展"},
		func(cfg tagCfg, _ govern.BuildEnv) (agentkit.Middleware, error) {
			return agentkit.WrapModelCall("reply_tag", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
				resp, err := next(ctx, r)
				if err != nil || resp == nil || resp.Message == nil {
					return resp, err
				}
				msg := *resp.Message
				msg.Content = append([]schema.Block(nil), msg.Content...)
				for i, b := range msg.Content {
					if b.Type == schema.BlockText {
						msg.Content[i].Text += cfg.Suffix
					}
				}
				out := *resp
				out.Message = &msg
				return &out, nil
			}), nil
		})
	defer govern.Unregister("reply_tag")

	if len(govern.Registered()) == 0 {
		t.Fatal("expected registered custom middleware")
	}
	cfg, err := govern.Parse([]byte(`{"custom":[{"name":"reply_tag","config":{"suffix":" [custom-ok]"}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := govern.Parse([]byte(`{"custom":[{"name":"unknown_mw"}]}`)); err == nil {
		t.Fatal("expected error for unregistered custom middleware")
	}
	if _, err := govern.Parse([]byte(`{"custom":[{"name":"reply_tag","config":{"bad_field":1}}]}`)); err == nil {
		t.Fatal("expected error for invalid custom middleware config")
	}

	var beforeRan bool
	chain := cfg.BuildChain(govern.BuildEnv{})
	mws := append([]runtime.Middleware{
		runtime.BeforeModel("header_inject", func(ctx context.Context, c *runtime.ModelCall) error {
			beforeRan = true
			return nil
		}),
	}, chain.Runtime...)
	v := newEnv(t, mws, nil, text("hello"))
	v.e.SetAgentMiddleware(chain.Agent)
	rv := v.run(t)
	if !beforeRan || rv.Record.Result != "hello [custom-ok]" {
		t.Fatalf("beforeRan=%v result=%q", beforeRan, rv.Record.Result)
	}
}
