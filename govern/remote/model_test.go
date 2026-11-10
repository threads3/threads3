package remote_test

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
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/govern/remote"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

type harness struct {
	e      *runtime.Engine
	models map[string]*fake.Model
}

func textStep(s string) fake.Step {
	return fake.Step{Message: &schema.Message{ID: "m-" + s, Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func useStep(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{ID: "m-" + id, Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func newHarness(t *testing.T, chain []agentkit.Middleware, tools []tool.Tool, steps ...fake.Step) harness {
	t.Helper()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	reg := tool.NewRegistry()
	for _, tl := range tools {
		_ = reg.Register(tl)
	}
	h := harness{models: map[string]*fake.Model{"fake": fake.New(fake.Config{Steps: steps}),
		"small": fake.New(fake.Config{Info: model.Info{Provider: "fake", Model: "small"}, Steps: []fake.Step{textStep("from small")}})}}
	ms := map[string]model.Model{}
	for k, v := range h.models {
		ms[k] = v
	}
	h.e, err = runtime.New(context.Background(), runtime.Config{Store: st, Models: ms, DefaultModel: "fake", Tools: reg,
		Workdir: t.TempDir(), AgentMiddleware: chain, Retry: model.RetryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.e.Close() })
	return h
}

func (h harness) run(t *testing.T, tools ...string) runtime.RunView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ref, err := h.e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "support", Model: "fake", Tools: tools,
		Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("hello there")})
	if err != nil {
		t.Fatal(err)
	}
	rv, err := h.e.WaitTerminal(ctx, ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	return rv
}

func (h harness) notes(t *testing.T, runID string) string {
	evs, _ := h.e.ReadEvents(context.Background(), runID, 0, 1000)
	var b strings.Builder
	for _, ev := range evs {
		if ev.Type == schema.EventMiddlewareApplied {
			b.Write(ev.Data)
		}
	}
	return b.String()
}

// svc answers per hook; it records every request.
type svc struct {
	mu     sync.Mutex
	reqs   []*remote.Request
	byHook func(r *remote.Request) string // decision JSON ("" = {})
}

func (s *svc) call(ctx context.Context, r *remote.Request) ([]byte, error) {
	// a real service sees JSON: round-trip the request
	raw, _ := json.Marshal(r)
	var wire remote.Request
	_ = json.Unmarshal(raw, &wire)
	r = &wire
	s.mu.Lock()
	s.reqs = append(s.reqs, r)
	s.mu.Unlock()
	d := s.byHook(r)
	if d == "" {
		d = "{}"
	}
	return []byte(`{"protocol":"middleware/v1","decision":` + d + `}`), nil
}

func (s *svc) count(hook string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.reqs {
		if r.Hook == hook {
			n++
		}
	}
	return n
}

func remoteMW(s *svc, spec remote.Spec, perms agentkit.Permissions) []agentkit.Middleware {
	spec.ID, spec.Revision = "ext", 1
	mw := (&remote.Middleware{Spec: spec, Agent: "support", Call: s.call}).Agentkit()
	if perms != nil {
		mw = agentkit.Restrict(perms, mw)
	}
	return []agentkit.Middleware{mw}
}

func pingTool(runs *atomic.Int32) tool.Tool {
	return tool.Func(tool.Spec{Name: "ping", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			runs.Add(1)
			return tool.TextResult("pong "+string(c.Input), false), nil
		})
}

func TestBeforeModelShapesTheRequestWithScopedDataAndFrequency(t *testing.T) {
	var runs atomic.Int32
	s := &svc{byHook: func(r *remote.Request) string {
		return `{"append_system":"遵守风控规范","remove_tools":["ping"]}`
	}}
	spec := remote.Spec{Hooks: []string{remote.HookBeforeModel}, Frequency: remote.Frequency{Mode: "every_n", N: 2},
		Scope: remote.DataScope{Messages: "window:2", Tools: "names"}}
	// the model calls "ping" even though turn 1 hid it (granted tool: still runs)
	h := newHarness(t, remoteMW(s, spec, govern.PermsTenant), []tool.Tool{pingTool(&runs)},
		useStep("c1", "ping", `{}`), useStep("c2", "ping", `{}`), textStep("done"))
	h.run(t, "ping")
	reqs := h.models["fake"].Requests()
	if len(reqs) != 3 || s.count("before_model") != 2 {
		t.Fatalf("model calls=%d external calls=%d (every_n:2 → turns 1 and 3)", len(reqs), s.count("before_model"))
	}
	if !strings.Contains(reqs[0].System, "遵守风控规范") || len(reqs[0].Tools) != 0 || reqs[0].ToolChoice != "none" {
		t.Fatalf("turn 1 request: system=%q tools=%v", reqs[0].System, reqs[0].Tools)
	}
	if strings.Contains(reqs[1].System, "遵守风控规范") || len(reqs[1].Tools) != 1 {
		t.Fatalf("turn 2 must not be shaped (frequency): %q %v", reqs[1].System, reqs[1].Tools)
	}
	// turn 3 data: last two messages, text only (tool results omitted), seqs, tool names, no system
	data, _ := json.Marshal(s.reqs[1].Data)
	if !strings.Contains(string(data), `"seq":`) || strings.Contains(string(data), "pong") || !strings.Contains(string(data), `"tools":["ping"]`) ||
		!strings.Contains(string(data), `"omitted":["system"]`) || s.reqs[1].Data["turn"] != float64(3) {
		t.Fatalf("turn 3 data %s", data)
	}
}

func TestFinishRouteAndFoldFollowPermissions(t *testing.T) {
	finish := &svc{byHook: func(r *remote.Request) string { return `{"finish":"系统维护中，请稍后再试"}` }}
	h := newHarness(t, remoteMW(finish, remote.Spec{Hooks: []string{remote.HookBeforeAgent}}, govern.PermsTenant), nil, textStep("never"))
	if rv := h.run(t); rv.Record.Result != "系统维护中，请稍后再试" || len(h.models["fake"].Requests()) != 0 {
		t.Fatalf("finish: %q", rv.Record.Result)
	}

	route := &svc{byHook: func(r *remote.Request) string { return `{"route_model":"small"}` }}
	// tenant tier: routing refused, the definition's model answers
	h = newHarness(t, remoteMW(route, remote.Spec{Hooks: []string{remote.HookBeforeModel}}, govern.PermsTenant), nil, textStep("from fake"))
	rv := h.run(t)
	if rv.Record.Result != "from fake" || !strings.Contains(h.notes(t, rv.Record.ID), "permission denied: route_model") {
		t.Fatalf("unapproved routing: %q", rv.Record.Result)
	}
	// approved per registration
	perms := append(append(agentkit.Permissions{}, govern.PermsTenant...), agentkit.PermRouteModel)
	h = newHarness(t, remoteMW(route, remote.Spec{Hooks: []string{remote.HookBeforeModel}}, perms), nil, textStep("from fake"))
	if rv := h.run(t); rv.Record.Result != "from small" {
		t.Fatalf("approved routing: %q", rv.Record.Result)
	}

	// fold the history once it holds a tool round
	var runs atomic.Int32
	fold := &svc{byHook: func(r *remote.Request) string {
		msgs, _ := r.Data["messages"].([]any)
		if len(msgs) >= 3 {
			last := msgs[len(msgs)-1].(map[string]any)
			return `{"fold_history":{"through":` + jsonNum(last["seq"]) + `,"summary":"已完成第一次查询"}}`
		}
		return ""
	}}
	h = newHarness(t, remoteMW(fold, remote.Spec{Hooks: []string{remote.HookBeforeModel}, Scope: remote.DataScope{Messages: "all"}}, govern.PermsTenant),
		[]tool.Tool{pingTool(&runs)}, useStep("c1", "ping", `{}`), textStep("done"))
	rv = h.run(t, "ping")
	evs, _ := h.e.ReadEvents(context.Background(), rv.Record.ID, 0, 500)
	edits := 0
	for _, ev := range evs {
		if ev.Type == schema.EventHistoryEdited {
			edits++
		}
	}
	second := h.models["fake"].Requests()[1]
	if edits != 1 || !strings.Contains(second.Messages[0].Content[0].Text, "已完成第一次查询") {
		t.Fatalf("fold: edits=%d first message=%+v", edits, second.Messages[0])
	}
}

func jsonNum(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestAfterModelAndPrepareToolCall(t *testing.T) {
	retry := &svc{byHook: func(r *remote.Request) string {
		if strings.Contains(r.Data["reply"].(string), "内部代号") {
			return `{"verdict":"retry","feedback":"不要透露内部代号"}`
		}
		return `{"replace_text":"【已审核】` + r.Data["reply"].(string) + `"}`
	}}
	h := newHarness(t, remoteMW(retry, remote.Spec{Hooks: []string{remote.HookAfterModel}}, govern.PermsTenant), nil,
		textStep("内部代号是 X1"), textStep("可以公开的答案"))
	rv := h.run(t)
	reqs := h.models["fake"].Requests()
	last := reqs[len(reqs)-1].Messages
	if rv.Record.Result != "【已审核】可以公开的答案" || len(reqs) != 2 || !strings.Contains(last[len(last)-1].Content[0].Text, "不要透露内部代号") {
		t.Fatalf("after_model: result=%q reqs=%d", rv.Record.Result, len(reqs))
	}
	// without edit_reply the rewrite is undone
	h = newHarness(t, remoteMW(retry, remote.Spec{Hooks: []string{remote.HookAfterModel}}, agentkit.Permissions{agentkit.PermRejectReply}), nil,
		textStep("可以公开的答案"))
	if rv := h.run(t); rv.Record.Result != "可以公开的答案" {
		t.Fatalf("unapproved rewrite: %q", rv.Record.Result)
	}

	var runs atomic.Int32
	prep := &svc{byHook: func(r *remote.Request) string { return `{"input":{"normalized":true}}` }}
	spec := remote.Spec{Hooks: []string{remote.HookPrepareToolCall}, Scope: remote.DataScope{ToolInput: true}}
	perms := append(append(agentkit.Permissions{}, govern.PermsTenant...), agentkit.PermPrepareToolInput)
	h = newHarness(t, remoteMW(prep, spec, perms), []tool.Tool{pingTool(&runs)}, useStep("c1", "ping", `{"raw":1}`), textStep("done"))
	rv = h.run(t, "ping")
	if string(rv.Calls[0].Input) != `{"normalized":true}` {
		t.Fatalf("approved rewrite: %s", rv.Calls[0].Input)
	}
	h = newHarness(t, remoteMW(prep, spec, govern.PermsTenant), []tool.Tool{pingTool(&runs)}, useStep("c1", "ping", `{"raw":1}`), textStep("done"))
	rv = h.run(t, "ping")
	if string(rv.Calls[0].Input) != `{"raw":1}` || rv.Calls[0].Status != store.CallSucceeded {
		t.Fatalf("unapproved rewrite must keep the input: %s", rv.Calls[0].Input)
	}
}

func TestRecordedResponsesAreReused(t *testing.T) {
	s := &svc{byHook: func(r *remote.Request) string { return `{"append_system":"x"}` }}
	m := (&remote.Middleware{Spec: remote.Spec{ID: "ext", Hooks: []string{remote.HookBeforeModel}, Scope: remote.DataScope{Messages: "all"}}, Call: s.call}).Agentkit()
	w := m.(agentkit.WrapModelCallHook)
	var sent string
	next := func(_ context.Context, r *agentkit.ModelRequest) (*agentkit.ModelResponse, error) {
		sent = r.System
		return &agentkit.ModelResponse{Message: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "ok"}}}}, nil
	}
	req := func(st kernel.State) *agentkit.ModelRequest {
		return &agentkit.ModelRequest{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}},
			State: st, Runtime: &agentkit.Runtime{Thread: "run_1"}}
	}
	resp, err := w.WrapModelCall(context.Background(), req(kernel.State{}), next)
	if err != nil || !strings.Contains(sent, "x") {
		t.Fatalf("%v %q", err, sent)
	}
	// the recorded response (committed with the step) is reused on a replay
	sent = ""
	if _, err := w.WrapModelCall(context.Background(), req(kernel.State{}.With(resp.Writes...)), next); err != nil || !strings.Contains(sent, "x") {
		t.Fatalf("%v %q", err, sent)
	}
	if s.count("before_model") != 1 {
		t.Fatalf("a recorded response must be reused: %d calls", s.count("before_model"))
	}
	// only model hooks keep records
	if _, ok := (&remote.Middleware{Spec: remote.Spec{Hooks: []string{remote.HookAfterAgent}}}).Agentkit().(agentkit.ChannelProvider); !ok {
		t.Fatal("akRemote is a ChannelProvider")
	}
}

// A deterministic service keeps a remote middleware within the durability
// contract.
func TestRemoteMiddlewareHonorsTheContract(t *testing.T) {
	s := &svc{byHook: func(r *remote.Request) string { return `{"append_system":"policy v1","remove_tools":["bash"]}` }}
	mw := (&remote.Middleware{Spec: remote.Spec{ID: "ext", Hooks: []string{remote.HookBeforeModel},
		Scope: remote.DataScope{Messages: "last_turn", Tools: "names"}}, Call: s.call}).Agentkit()
	mwtest.Check(t, mw)
}

func TestModelScopeValidation(t *testing.T) {
	for _, bad := range []remote.Spec{
		{ID: "x", Hooks: []string{remote.HookBeforeModel}, Scope: remote.DataScope{Messages: "window:0"}},
		{ID: "x", Hooks: []string{remote.HookBeforeModel}, Scope: remote.DataScope{Messages: "window:3x"}},
		{ID: "x", Hooks: []string{remote.HookBeforeModel}, Scope: remote.DataScope{MessageParts: []string{"secrets"}}},
		{ID: "x", Hooks: []string{remote.HookBeforeModel}, Scope: remote.DataScope{Tools: "all"}},
		{ID: "x", Hooks: []string{remote.HookBeforeModel}, Frequency: remote.Frequency{Mode: "every_n", N: 1}},
		{ID: "x", Hooks: []string{remote.HookBeforeModel}, Frequency: remote.Frequency{Mode: "hourly"}},
	} {
		if err := bad.Validate(); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	every, first, n3 := remote.Frequency{}, remote.Frequency{Mode: "first"}, remote.Frequency{Mode: "every_n", N: 3}
	if remote.Sparser(n3, every) != n3 || remote.Sparser(n3, first) != first || remote.Sparser(every, n3) != n3 ||
		remote.Sparser(n3, remote.Frequency{Mode: "every_n", N: 2}) != n3 {
		t.Fatal("an agent may only call less often")
	}
	if !n3.Due(1) || n3.Due(2) || !n3.Due(4) || !first.Due(1) || first.Due(2) {
		t.Fatal("due")
	}
}
