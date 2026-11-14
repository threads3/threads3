package remote_test

import (
	"context"
	"encoding/json"
	"errors"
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

// service is a scripted remote endpoint recording what it received.
type service struct {
	mu   sync.Mutex
	reqs []*remote.Request
	resp func(r *remote.Request) ([]byte, error)
}

func (s *service) call(ctx context.Context, r *remote.Request) ([]byte, error) {
	s.mu.Lock()
	s.reqs = append(s.reqs, r)
	s.mu.Unlock()
	return s.resp(r)
}

func reply(decision string) func(*remote.Request) ([]byte, error) {
	return func(*remote.Request) ([]byte, error) {
		return []byte(`{"protocol":"middleware/v1","decision":` + decision + `,"note":"ok"}`), nil
	}
}

func toolCall(input string) *remote.ToolCall {
	return &remote.ToolCall{RunID: "run_1", TaskID: "task_1", CallID: "call_1",
		Spec: tool.Spec{Name: "bash", Effect: tool.EffectExec}, Input: json.RawMessage(input)}
}

func mw(s *service, hooksOn []string, scope remote.DataScope, fail agentkit.FailMode) *remote.Middleware {
	return &remote.Middleware{Spec: remote.Spec{ID: "risk", Revision: 2, Hooks: hooksOn, Scope: scope, Fail: fail},
		Agent: "support", AgentVersion: 7, Config: json.RawMessage(`{"threshold":0.8}`), Call: s.call}
}

func TestGuardVerdictsAndScopedData(t *testing.T) {
	s := &service{resp: reply(`{"verdict":"deny","reason":"rm -rf"}`)}
	m := mw(s, []string{remote.HookBeforeToolCall}, remote.DataScope{}, agentkit.FailDefault)
	out := m.BeforeToolCall(context.Background(), toolCall(`{"command":"rm -rf /"}`))
	if out.Decision != hooks.DecDeny || out.Reason != "rm -rf" || len(out.Traces) != 1 || out.Traces[0].Matcher != "risk" || out.Traces[0].Output != "ok" {
		t.Fatalf("outcome %+v", out)
	}
	r := s.reqs[0]
	if r.Protocol != remote.Protocol || r.Hook != "before_tool_call" || r.Middleware.Revision != 2 || r.Agent.Version != 7 ||
		string(r.Config) != `{"threshold":0.8}` || r.Run.RunID != "run_1" || !strings.HasPrefix(r.Delivery, "d_") {
		t.Fatalf("request %+v", r)
	}
	// the default scope sends no input
	if _, ok := r.Data["input"]; ok || r.Data["tool"] != "bash" {
		t.Fatalf("data %+v", r.Data)
	}
	// declared scope: input sent, long text truncated and marked
	s.reqs = nil
	m.Spec.Scope = remote.DataScope{ToolInput: true, MaxChars: 100}
	m.BeforeToolCall(context.Background(), toolCall(`{"command":"`+strings.Repeat("x", 300)+`"}`))
	if d := s.reqs[0].Data; d["truncated"] != true || len(d["input_text"].(string)) != 100 {
		t.Fatalf("truncation %+v", d)
	}
	// same call → same delivery id; another call id → another
	a := remote.Delivery(m.Spec, "before_tool_call", "run_1", "call_1", map[string]any{"x": 1})
	if a != remote.Delivery(m.Spec, "before_tool_call", "run_1", "call_1", map[string]any{"x": 1}) ||
		a == remote.Delivery(m.Spec, "before_tool_call", "run_1", "call_2", map[string]any{"x": 1}) {
		t.Fatal("delivery ids")
	}
}

func TestMalformedResponsesFailPerFailMode(t *testing.T) {
	for _, bad := range []func(*remote.Request) ([]byte, error){
		func(*remote.Request) ([]byte, error) { return nil, errors.New("HTTP 502") },
		func(*remote.Request) ([]byte, error) { return []byte(`not json`), nil },
		func(*remote.Request) ([]byte, error) {
			return []byte(`{"protocol":"middleware/v2","decision":{}}`), nil
		},
		reply(`{"verdict":"deny","grant_tools":["x"]}`), // a field this hook does not allow
		reply(`{"verdict":"maybe"}`),
		func(*remote.Request) ([]byte, error) {
			return []byte(`{"protocol":"middleware/v1","decision":{},"extra":1}`), nil
		},
	} {
		s := &service{resp: bad}
		closed := mw(s, []string{remote.HookBeforeToolCall, remote.HookAfterToolCall}, remote.DataScope{}, agentkit.FailDefault)
		if out := closed.BeforeToolCall(context.Background(), toolCall(`{}`)); out.Decision != hooks.DecDeny || out.Traces[0].Err == "" {
			t.Fatalf("guard default must fail closed: %+v", out)
		}
		post := closed.AfterToolCall(context.Background(), toolCall(`{}`), "secret result", false)
		if post.Text == nil || !strings.Contains(*post.Text, "withheld") || !post.IsError {
			t.Fatalf("after_tool_call must withhold: %+v", post)
		}
		open := mw(s, []string{remote.HookBeforeToolCall}, remote.DataScope{}, agentkit.FailOpen)
		if out := open.BeforeToolCall(context.Background(), toolCall(`{}`)); out.Decision != hooks.DecNone || out.Traces[0].Err == "" {
			t.Fatalf("fail-open: %+v", out)
		}
	}
}

func TestTimeoutAndBreaker(t *testing.T) {
	m := mw(&service{}, []string{remote.HookBeforeToolCall}, remote.DataScope{}, agentkit.FailOpen)
	m.Spec.Timeout = 50 * time.Millisecond
	m.Call = func(ctx context.Context, r *remote.Request) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	start := time.Now()
	if out := m.BeforeToolCall(context.Background(), toolCall(`{}`)); !strings.Contains(out.Traces[0].Err, "deadline") || time.Since(start) > time.Second {
		t.Fatalf("timeout: %+v", out)
	}

	now := time.Unix(1000, 0)
	b := &remote.Breaker{Threshold: 3, Cooldown: 30 * time.Second, Now: func() time.Time { return now }}
	var calls atomic.Int32
	m = mw(&service{}, []string{remote.HookBeforeToolCall}, remote.DataScope{}, agentkit.FailDefault)
	m.Breaker = b
	m.Call = func(ctx context.Context, r *remote.Request) ([]byte, error) {
		calls.Add(1)
		return nil, errors.New("down")
	}
	for i := 0; i < 5; i++ {
		m.BeforeToolCall(context.Background(), toolCall(`{}`))
	}
	if calls.Load() != 3 || !b.Open() {
		t.Fatalf("breaker: calls=%d open=%v", calls.Load(), b.Open())
	}
	out := m.BeforeToolCall(context.Background(), toolCall(`{}`))
	if !strings.Contains(out.Traces[0].Err, "circuit open") || out.Decision != hooks.DecDeny {
		t.Fatalf("open breaker: %+v", out)
	}
	// after the cooldown one probe goes out; its failure reopens at once
	now = now.Add(31 * time.Second)
	m.BeforeToolCall(context.Background(), toolCall(`{}`))
	if calls.Load() != 4 || !b.Open() {
		t.Fatalf("probe: calls=%d open=%v", calls.Load(), b.Open())
	}
	now = now.Add(31 * time.Second)
	m.Call = func(ctx context.Context, r *remote.Request) ([]byte, error) {
		calls.Add(1)
		return []byte(`{"protocol":"middleware/v1"}`), nil
	}
	m.BeforeToolCall(context.Background(), toolCall(`{}`))
	if b.Open() {
		t.Fatal("a successful probe closes the breaker")
	}
}

func TestSpecValidate(t *testing.T) {
	ok := remote.Spec{ID: "x", Hooks: []string{remote.HookAfterAgent}}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []remote.Spec{
		{Hooks: []string{remote.HookAfterAgent}},
		{ID: "x"},
		{ID: "x", Hooks: []string{"wrap_model_call"}}, // never remote
		{ID: "x", Hooks: []string{remote.HookAfterAgent}, Timeout: time.Minute},
		{ID: "x", Hooks: []string{remote.HookAfterAgent}, Scope: remote.DataScope{MaxChars: 10}},
	} {
		if err := bad.Validate(); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

// Through the engine: the remote guard denies a call, rewrites a result
// and is notified at the end; the decisions show up as hook traces.
func TestRemoteMiddlewareInTheEngine(t *testing.T) {
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var ran atomic.Int32
	reg := tool.NewRegistry()
	_ = reg.Register(tool.Func(tool.Spec{Name: "lookup", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			ran.Add(1)
			return tool.TextResult("phone 13800138000", false), nil
		}))
	var notified atomic.Value
	s := &service{resp: func(r *remote.Request) ([]byte, error) {
		switch r.Hook {
		case "before_tool_call":
			var in map[string]any
			b, _ := json.Marshal(r.Data["input"])
			_ = json.Unmarshal(b, &in)
			if in["q"] == "blocked" {
				return []byte(`{"protocol":"middleware/v1","decision":{"verdict":"deny","reason":"blocked by risk"}}`), nil
			}
			return []byte(`{"protocol":"middleware/v1","decision":{"verdict":"allow"}}`), nil
		case "after_tool_call":
			text := strings.ReplaceAll(r.Data["result"].(string), "13800138000", "***")
			b, _ := json.Marshal(map[string]any{"protocol": "middleware/v1", "decision": map[string]any{"text": text}})
			return b, nil
		default:
			notified.Store(r.Data["status"])
			return []byte(`{"protocol":"middleware/v1"}`), nil
		}
	}}
	m := mw(s, []string{remote.HookBeforeToolCall, remote.HookAfterToolCall, remote.HookAfterAgent},
		remote.DataScope{ToolInput: true, ToolResult: true}, agentkit.FailDefault)
	toolUse := func(id, input string) fake.Step {
		return fake.Step{Message: &schema.Message{ID: "m-" + id, Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
			Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: "lookup", Input: json.RawMessage(input)}}}}
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{toolUse("c1", `{"q":"blocked"}`), toolUse("c2", `{"q":"ada"}`),
		{Message: &schema.Message{ID: "m-done", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: st, Models: map[string]model.Model{"fake": fm}, DefaultModel: "fake",
		Tools: reg, Workdir: t.TempDir(), AgentMiddleware: []agentkit.Middleware{agentkit.Restrict(govern.PermsTenant, m.Agentkit())}, Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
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
	if ran.Load() != 1 || rv.Calls[0].Status != store.CallDenied || !strings.Contains(text(rv.Calls[0]), "blocked by risk") ||
		text(rv.Calls[1]) != "phone ***" {
		t.Fatalf("ran=%d calls=%+v / %q / %q", ran.Load(), rv.Calls, text(rv.Calls[0]), text(rv.Calls[1]))
	}
	deadline := time.Now().Add(5 * time.Second)
	for notified.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if notified.Load() != "succeeded" {
		t.Fatalf("after_agent: %v", notified.Load())
	}
	// guard requests carry the tool call id (distinct deliveries per call)
	var ids []string
	for _, r := range s.reqs {
		if r.Hook == "before_tool_call" {
			ids = append(ids, r.Delivery)
		}
	}
	if len(ids) != 2 || ids[0] == ids[1] {
		t.Fatalf("deliveries %v", ids)
	}
	evs, _ := e.ReadEvents(ctx, ref.RunID, 0, 500)
	var traces int
	for _, ev := range evs {
		if ev.Type == schema.EventHookRan && strings.Contains(string(ev.Data), `"matcher":"risk"`) {
			traces++
		}
	}
	if traces < 3 {
		t.Fatalf("hook traces: %d", traces)
	}
}

func TestConfigExternalValidationAndBuild(t *testing.T) {
	bad := []string{
		`{"external":[{"id":"Bad-ID"}]}`,
		`{"external":[{"id":"a"},{"id":"a"}]}`,
		`{"external":[{"id":"a","config":[1]}]}`,
		`{"external":[{"id":"a"},{"id":"b"},{"id":"c"},{"id":"d"},{"id":"e"}]}`,
		`{"external":[{"id":"a","place":{"phase":15}}]}`,
	}
	for _, raw := range bad {
		if _, err := govern.Parse([]byte(raw)); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	c, err := govern.Parse([]byte(`{"tool_limit":{"per_run":{"x":1}},"external":[{"id":"risk","config":{"k":1},"place":{"phase":10},"revision":2}]}`))
	if err != nil {
		t.Fatal(err)
	}
	var got govern.ExternalConfig
	chain := c.BuildAgentkit(govern.BuildEnv{External: func(ec govern.ExternalConfig) (agentkit.Middleware, error) {
		got = ec
		return (&remote.Middleware{Spec: remote.Spec{ID: ec.ID, Revision: ec.Revision, Hooks: []string{remote.HookAfterAgent}}}).Agentkit(), nil
	}})
	if len(chain) != 2 || chain[0].Name() != "risk" || got.Revision != 2 || string(got.Config) != `{"k":1}` {
		t.Fatalf("chain=%v ext=%+v", chain, got)
	}
	// without a resolver the externals are skipped
	if chain := c.BuildAgentkit(govern.BuildEnv{}); len(chain) != 1 {
		t.Fatalf("no resolver: %v", chain)
	}
}
