package policy

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/threads3/framework/tool"
)

func spec(effect tool.Effect) tool.Spec {
	return tool.Spec{Name: "t", Effect: effect}
}

func TestModeDefaults(t *testing.T) {
	tests := []struct {
		mode   Mode
		effect tool.Effect
		want   Decision
	}{
		{ModeSuggest, tool.EffectReadOnly, DecisionAllow},
		{ModeSuggest, tool.EffectWorkspaceWrite, DecisionAsk},
		{ModeSuggest, tool.EffectExec, DecisionAsk},
		{ModeSuggest, tool.EffectExternalWrite, DecisionAsk},
		{ModeAutoEdit, tool.EffectReadOnly, DecisionAllow},
		{ModeAutoEdit, tool.EffectWorkspaceWrite, DecisionAllow},
		{ModeAutoEdit, tool.EffectExec, DecisionAsk},
		{ModeAutoEdit, tool.EffectExternalWrite, DecisionAsk},
		{ModeFullAuto, tool.EffectReadOnly, DecisionAllow},
		{ModeFullAuto, tool.EffectWorkspaceWrite, DecisionAllow},
		{ModeFullAuto, tool.EffectExec, DecisionAllow},
		{ModeFullAuto, tool.EffectExternalWrite, DecisionAllow},
		{ModePlan, tool.EffectReadOnly, DecisionAllow},
		{ModePlan, tool.EffectWorkspaceWrite, DecisionDeny},
		{ModePlan, tool.EffectExec, DecisionDeny},
		{ModePlan, tool.EffectExternalWrite, DecisionDeny},
		{"", tool.EffectReadOnly, DecisionAllow},    // empty behaves like suggest
		{"bogus", tool.EffectReadOnly, DecisionAsk}, // unknown fails closed
	}
	for _, tt := range tests {
		got := Evaluate(Config{Mode: tt.mode}, spec(tt.effect), nil, Env{})
		if got != tt.want {
			t.Errorf("mode=%v effect=%v: %v, want %v", tt.mode, tt.effect, got, tt.want)
		}
	}
}

func TestRulesPrecedence(t *testing.T) {
	cfg := Config{
		Mode: ModeFullAuto,
		Rules: []Rule{
			{Tool: "danger*", Decision: DecisionAsk},
			{Tool: "danger*", Decision: DecisionDeny},
			{Tool: "dangerous", Decision: DecisionAllow},
		},
	}
	if got := Evaluate(cfg, tool.Spec{Name: "dangerous"}, nil, Env{}); got != DecisionDeny {
		t.Fatalf("got %v", got)
	}
	// Non-matching name falls back to mode default.
	if got := Evaluate(cfg, tool.Spec{Name: "safe"}, nil, Env{}); got != DecisionAllow {
		t.Fatalf("got %v", got)
	}
}

func TestRuleAskBeatsAllow(t *testing.T) {
	cfg := Config{
		Mode: ModeSuggest,
		Rules: []Rule{
			{Tool: "*", Decision: DecisionAllow},
			{Tool: "net_*", Decision: DecisionAsk},
		},
	}
	if got := Evaluate(cfg, tool.Spec{Name: "net_fetch", Effect: tool.EffectReadOnly}, nil, Env{}); got != DecisionAsk {
		t.Fatalf("got %v", got)
	}
	if got := Evaluate(cfg, tool.Spec{Name: "read_file", Effect: tool.EffectReadOnly}, nil, Env{}); got != DecisionAllow {
		t.Fatalf("got %v", got)
	}
}

func TestDenyInFullAuto(t *testing.T) {
	cfg := Config{
		Mode:  ModeFullAuto,
		Rules: []Rule{{Tool: "bash", Decision: DecisionDeny}},
	}
	if got := Evaluate(cfg, tool.Spec{Name: "bash", Effect: tool.EffectExec},
		json.RawMessage(`{}`), Env{}); got != DecisionDeny {
		t.Fatalf("got %v", got)
	}
}

func TestBadPatternIgnored(t *testing.T) {
	cfg := Config{
		Mode:  ModeSuggest,
		Rules: []Rule{{Tool: "[", Decision: DecisionDeny}},
	}
	got := Evaluate(cfg, tool.Spec{Name: "x", Effect: tool.EffectReadOnly}, nil, Env{})
	if got != DecisionAllow {
		t.Fatalf("got %v", got)
	}
}

// TestSandboxedAutoEdit: auto-edit auto-approves exec only when the call
// runs inside a sandbox; suggest is unaffected.
func TestSandboxedAutoEdit(t *testing.T) {
	cfg := Config{Mode: ModeAutoEdit}
	spec := tool.Spec{Name: "bash", Effect: tool.EffectExec}
	if got := Evaluate(cfg, spec, nil, Env{Sandboxed: true}); got != DecisionAllow {
		t.Fatalf("sandboxed exec in auto-edit: %v, want allow", got)
	}
	if got := Evaluate(cfg, spec, nil, Env{}); got != DecisionAsk {
		t.Fatalf("unsandboxed exec in auto-edit: %v, want ask", got)
	}
	if got := Evaluate(Config{Mode: ModeSuggest}, spec, nil,
		Env{Sandboxed: true}); got != DecisionAsk {
		t.Fatalf("sandboxed exec in suggest: %v, want ask", got)
	}
	// A matching rule still overrides the env.
	if got := Evaluate(Config{Mode: ModeAutoEdit,
		Rules: []Rule{{Tool: "bash", Decision: DecisionDeny}}}, spec, nil,
		Env{Sandboxed: true}); got != DecisionDeny {
		t.Fatalf("deny rule vs sandboxed: %v, want deny", got)
	}
}

// TestStricter covers the config-level strictness helper used for
// sub-agent definitions: the tighter mode wins, rules union, and the
// shorter approval TTL applies.
func TestStricter(t *testing.T) {
	// Mode: suggest beats full-auto (child cannot weaken the parent).
	got := Stricter(Config{Mode: ModeSuggest}, Config{Mode: ModeFullAuto})
	if got.Mode != ModeSuggest {
		t.Fatalf("mode = %s, want suggest", got.Mode)
	}
	got = Stricter(Config{Mode: ModeFullAuto}, Config{Mode: ModeAutoEdit})
	if got.Mode != ModeAutoEdit {
		t.Fatalf("mode = %s, want auto-edit", got.Mode)
	}
	// Rules union.
	got = Stricter(
		Config{Rules: []Rule{{Tool: "a", Decision: DecisionDeny}}},
		Config{Rules: []Rule{{Tool: "b", Decision: DecisionAsk}}})
	if len(got.Rules) != 2 {
		t.Fatalf("rules = %+v", got.Rules)
	}
	// TTL: shorter wins; zero reads as the default.
	got = Stricter(Config{ApprovalTTL: time.Hour}, Config{ApprovalTTL: 5 * time.Minute})
	if got.ApprovalTTL != 5*time.Minute {
		t.Fatalf("ttl = %s", got.ApprovalTTL)
	}
	got = Stricter(Config{}, Config{ApprovalTTL: time.Minute})
	if got.ApprovalTTL != time.Minute {
		t.Fatalf("ttl vs default = %s", got.ApprovalTTL)
	}
}

func TestPlanModeDeniesWritesEvenWithAllowRules(t *testing.T) {
	cfg := Config{Mode: ModePlan, Rules: []Rule{{Tool: "*", Decision: DecisionAllow}}}
	if got := Evaluate(cfg, spec(tool.EffectWorkspaceWrite), nil, Env{Sandboxed: true}); got != DecisionDeny {
		t.Fatalf("an allow rule loosened plan mode: %v", got)
	}
	if got := Evaluate(cfg, spec(tool.EffectReadOnly), nil, Env{}); got != DecisionAllow {
		t.Fatalf("read-only under plan: %v", got)
	}
	// a deny rule still applies to read-only tools
	cfg = Config{Mode: ModePlan, Rules: []Rule{{Tool: "t", Decision: DecisionDeny}}}
	if got := Evaluate(cfg, spec(tool.EffectReadOnly), nil, Env{}); got != DecisionDeny {
		t.Fatalf("deny rule: %v", got)
	}
}

func TestPlanIsTheStrictestModeAndValid(t *testing.T) {
	for _, other := range []Mode{ModeSuggest, ModeAutoEdit, ModeFullAuto} {
		if Stricter(Config{Mode: other}, Config{Mode: ModePlan}).Mode != ModePlan || Stricter(Config{Mode: ModePlan}, Config{Mode: other}).Mode != ModePlan {
			t.Fatalf("plan must win against %s", other)
		}
	}
	for _, m := range []Mode{ModeSuggest, ModeAutoEdit, ModeFullAuto, ModePlan} {
		if !m.Valid() {
			t.Errorf("%s not valid", m)
		}
	}
	if Mode("bogus").Valid() || Mode("").Valid() {
		t.Fatal("invalid modes accepted")
	}
}
