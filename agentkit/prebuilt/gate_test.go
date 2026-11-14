package prebuilt

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func TestGate(t *testing.T) {
	write := tool.Spec{Name: "write_file", Effect: tool.EffectWorkspaceWrite}
	plan := &PolicyConfig{Policy: policy.Config{Mode: policy.ModePlan}}
	if v := Gate(plan, write, nil, hooks.PreOutcome{}); v.Decision != policy.DecisionDeny || !strings.Contains(v.Deny, "plan mode") {
		t.Fatalf("plan mode: %+v", v)
	}
	auto := &PolicyConfig{Policy: policy.Config{Mode: policy.ModeFullAuto}}
	if v := Gate(auto, write, nil, hooks.PreOutcome{}); v.Decision != policy.DecisionAllow {
		t.Fatalf("full-auto: %+v", v)
	}
	// a hook deny wins over allow; its reason is clipped on a rune boundary
	reason := strings.Repeat("禁", 600)
	v := Gate(auto, write, nil, hooks.PreOutcome{Decision: hooks.DecDeny, Reason: reason})
	if v.Decision != policy.DecisionDeny || !strings.HasPrefix(v.Deny, "tool call blocked by hook: ") || strings.ContainsRune(v.Deny, '\uFFFD') {
		t.Fatalf("hook deny: %+v", v)
	}
	if v := Gate(nil, write, nil, hooks.PreOutcome{Decision: hooks.DecAsk, Reason: "check"}); v.Decision != policy.DecisionAsk || v.Reason != "hook: check" {
		t.Fatalf("hook ask: %+v", v)
	}
	classified := tool.Spec{Name: "bash", Effect: tool.EffectExec, Classify: func(json.RawMessage) string { return "git_discard" }}
	if v := Gate(nil, classified, nil, hooks.PreOutcome{Decision: hooks.DecAsk, Reason: "x"}); v.Reason != ClassReason("git_discard") {
		t.Fatalf("a class names the reason: %+v", v)
	}
}

func TestApplyPost(t *testing.T) {
	img := schema.Block{Type: schema.BlockImage}
	res := tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "a"}, img, {Type: schema.BlockText, Text: "b"}}}
	text := "new"
	out := ApplyPost(res, hooks.PostOutcome{Text: &text, Append: "[hook] x", IsError: true})
	if len(out.Content) != 3 || out.Content[0].Text != "new" || out.Content[1].Type != schema.BlockImage || out.Content[2].Text != "[hook] x" || !out.IsError {
		t.Fatalf("%+v", out)
	}
	if len(res.Content) != 3 || res.Content[0].Text != "a" || res.IsError {
		t.Fatal("ApplyPost edited its input")
	}
}
