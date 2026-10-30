package middleware_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/middleware/mwtest"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

// Every built-in that prepares requests honors the durability contract,
// alone and as the configured chain.
func TestBuiltinsHonorTheDurabilityContract(t *testing.T) {
	selector := func() runtime.Middleware {
		pick := schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: `["api__crm__op07","api__crm__op11"]`}}}
		steps := make([]fake.Step, 16)
		for i := range steps {
			steps[i] = fake.Step{Message: &pick}
		}
		return middleware.NewToolSelector(fake.New(fake.Config{Steps: steps}), 10, 5, nil)
	}
	for _, tc := range []struct {
		name string
		mws  []runtime.Middleware
	}{
		{"keyword_reply", []runtime.Middleware{middleware.KeywordReply{Rules: []middleware.ReplyRule{{Pattern: "picture", Reply: "no pictures"}}}}},
		{"model_limit", []runtime.Middleware{middleware.ModelLimit{PerTask: 5}}},
		{"compact_tool", []runtime.Middleware{middleware.CompactTool{}}},
		{"tool_selector", []runtime.Middleware{selector()}},
		{"truncate_args", []runtime.Middleware{middleware.TruncateArgs{Trigger: 2000, Keep: 2, MaxChars: 100}}},
		{"clear_tool_results", []runtime.Middleware{middleware.ClearToolResults{Trigger: 2000, Keep: 2, PreviewLines: 3}}},
		{"unsupported_content", []runtime.Middleware{middleware.UnsupportedContent{Enabled: true}}},
		{"skills_capability", []runtime.Middleware{runtime.SkillsCapability{Catalog: skillCatalog(t)}}},
		{"dynamic_prompt", []runtime.Middleware{middleware.DynamicPrompt{Label: "p", Func: func(c *runtime.ModelCall) string { return "turn rules" }}}},
		{"chain", mustBuild(t, `{"keyword_reply":{"rules":[{"pattern":"^never$","reply":"x"}]},"model_limit":{"per_task":9},"compact_tool":{},
			"truncate_args":{"trigger":2000,"keep":2,"max_chars":100},"clear_tool_results":{"trigger":2000,"keep":2},"unsupported_content":{"enabled":true},
			"tool_limit":{"per_run":{"*":3}},"reply_redact":{"rules":[{"pattern":"\\d{11}"}]}}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mwtest.Check(t, tc.mws)
			// the cases must exercise the middleware, not pass trivially
			acted := false
			for _, c := range mwtest.DefaultCases() {
				before, _ := json.Marshal(c.Request)
				mc := &runtime.ModelCall{Turn: c.Turn, Definition: c.Definition, Capabilities: c.Capabilities, Request: c.Request, State: runtime.NewState()}
				out := runtime.RunBeforeModel(context.Background(), tc.mws, mc, c.Turn == 1)
				after, _ := json.Marshal(mc.Request)
				acted = acted || out.Finish != nil || len(out.Notes) > 0 || len(mc.State.PendingWrites()) > 0 || string(before) != string(after)
			}
			if !acted {
				t.Fatal("no default case exercised this middleware")
			}
		})
	}
}

func mustBuild(t *testing.T, raw string) []runtime.Middleware {
	t.Helper()
	c, err := govern.Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return c.Build(govern.BuildEnv{ResolveModel: func(string) (model.Model, error) { return nil, nil }})
}

// The contract catches the two classic mistakes.
func TestMwtestCatchesBreaches(t *testing.T) {
	var c mwtest.Case
	for _, dc := range mwtest.DefaultCases() {
		if dc.Name == "long_tool_history" {
			c = dc
		}
	}
	n := 0
	clock := runtime.BeforeModel("clock", func(ctx context.Context, mc *runtime.ModelCall) error {
		n++
		mc.Request.System += string(rune('a' + n)) // differs per run
		return nil
	})
	if err := mwtest.CheckCase(t, []runtime.Middleware{clock}, c); err == nil {
		t.Fatal("a non-deterministic request must be reported")
	}
	inPlace := runtime.BeforeModel("in_place", func(ctx context.Context, mc *runtime.ModelCall) error {
		mc.Request.Messages[0].Content[0].Text = "edited" // shares memory with the stored history
		return nil
	})
	if err := mwtest.CheckCase(t, []runtime.Middleware{inPlace}, c); err == nil {
		t.Fatal("an in-place history edit must be reported")
	}
	// a fold proposed on every history never converges
	always := runtime.BeforeModel("always", func(ctx context.Context, mc *runtime.ModelCall) error {
		if h := mc.History(); len(h) > 0 {
			mc.ProposeHistoryEdit("always", runtime.HistoryEdit{ThroughSeq: h[0].Seq, Summary: "s"})
		}
		return nil
	})
	if err := mwtest.CheckCase(t, []runtime.Middleware{always}, c); err == nil || !strings.Contains(err.Error(), "another history edit") {
		t.Fatalf("a non-converging edit must be reported: %v", err)
	}
}

var (
	visits = runtime.NewReducedKey("state_test", "visits", runtime.ReduceSum[int]())
	seen   = runtime.NewReducedKey("state_test", "seen", runtime.ReduceAppend[string](3))
	flags  = runtime.NewReducedKey("state_test", "flags", runtime.ReduceMerge[bool]())
	label  = runtime.NewStateKey[string]("state_test", "label")
)

func TestTypedStateKeysAndReducers(t *testing.T) {
	s := runtime.NewState()
	for _, x := range []string{"a", "b", "c", "d"} {
		if err := visits.Update(s, 1); err != nil {
			t.Fatal(err)
		}
		_ = seen.Update(s, []string{x})
	}
	_ = flags.Update(s, map[string]bool{"x": true})
	_ = flags.Update(s, map[string]bool{"y": true, "x": false})
	_ = label.Set(s, "hello")
	if err := label.Update(s, "nope"); err == nil {
		t.Fatal("Update on a plain key must fail")
	}
	// reload from the recorded writes (what loadState does)
	r := runtime.NewState(s.PendingWrites()...)
	v, _ := visits.Get(r)
	sn, _ := seen.Get(r)
	fl, _ := flags.Get(r)
	lb, _ := label.Get(r)
	if v != 4 || len(sn) != 3 || sn[0] != "b" || fl["x"] || !fl["y"] || lb != "hello" {
		t.Fatalf("visits=%d seen=%v flags=%v label=%q", v, sn, fl, lb)
	}
	// two hooks that loaded the same state and each counted once: both count
	base := s.PendingWrites()
	h1, h2 := runtime.NewState(base...), runtime.NewState(base...)
	_ = visits.Update(h1, 1)
	_ = visits.Update(h2, 1)
	merged := runtime.NewState(append(append(base, h1.PendingWrites()...), h2.PendingWrites()...)...)
	if v, _ := visits.Get(merged); v != 6 {
		t.Fatalf("concurrent updates lost: %d", v)
	}
	// a legacy Set total is the starting point of later deltas
	legacy := runtime.NewState(runtime.StateWrite{Middleware: "model_limit", Key: "calls", Value: json.RawMessage(`7`)})
	limit := middleware.ModelLimit{PerTask: 100}
	if err := limit.BeforeModel(context.Background(), &runtime.ModelCall{State: legacy}); err != nil {
		t.Fatal(err)
	}
	var n int
	seed := []runtime.StateWrite{{Middleware: "model_limit", Key: "calls", Value: json.RawMessage(`7`)}}
	runtime.NewState(append(seed, legacy.PendingWrites()...)...).Get("model_limit", "calls", &n)
	if n != 8 {
		t.Fatalf("legacy fold = %d", n)
	}
}

// The extended contract catches nondeterministic replies and tool
// decisions, and in-place input edits.
func TestMwtestCatchesReplyAndToolBreaches(t *testing.T) {
	c := mwtest.DefaultCases()[0]
	n := 0
	flaky := &runtime.FuncMiddleware{ID: "flaky", AfterModelFn: func(ctx context.Context, mc *runtime.ModelCall, msg *schema.Message) error {
		n++
		msg.Content[0].Text += fmt.Sprint(n)
		return nil
	}}
	if err := mwtest.CheckCase(t, []runtime.Middleware{flaky}, c); err == nil || !strings.Contains(err.Error(), "after_model") {
		t.Fatalf("nondeterministic after_model: %v", err)
	}
	k := 0
	coin := &runtime.FuncMiddleware{ID: "coin", BeforeToolCallFn: func(ctx context.Context, tc *runtime.ToolCall) hooks.PreOutcome {
		k++
		if k%2 == 0 {
			return hooks.PreOutcome{Decision: hooks.DecDeny, Reason: "random"}
		}
		return hooks.PreOutcome{}
	}}
	if err := mwtest.CheckCase(t, []runtime.Middleware{coin}, c); err == nil || !strings.Contains(err.Error(), "tool hooks") {
		t.Fatalf("nondeterministic guard: %v", err)
	}
	inplace := &runtime.FuncMiddleware{ID: "inplace", PrepareToolCallFn: func(ctx context.Context, tc *runtime.ToolCall) (json.RawMessage, error) {
		if len(tc.Input) > 2 {
			tc.Input[2] = 'X'
		}
		return nil, nil
	}}
	if err := mwtest.CheckCase(t, []runtime.Middleware{inplace}, c); err == nil || !strings.Contains(err.Error(), "in place") {
		t.Fatalf("in-place input edit: %v", err)
	}
}
