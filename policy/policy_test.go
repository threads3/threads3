package policy

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/threads3/threads3/tool"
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
	// An allow rule from a looser policy must not bypass a stricter mode.
	bash := tool.Spec{Name: "bash", Effect: tool.EffectExec}
	merged := Stricter(
		Config{Mode: ModeAutoEdit, Rules: []Rule{{Tool: "bash", Decision: DecisionAllow}}},
		Config{Mode: ModeSuggest},
	)
	if d := Evaluate(merged, bash, nil, Env{}); d != DecisionAsk {
		t.Fatalf("allow rule leaked past suggest mode: got %v, want ask", d)
	}
	// Child cannot escalate past parent suggest via an allow rule.
	merged = Stricter(
		Config{Mode: ModeSuggest},
		Config{Mode: ModeFullAuto, Rules: []Rule{{Tool: "bash", Decision: DecisionAllow}}},
	)
	if d := Evaluate(merged, bash, nil, Env{}); d != DecisionAsk {
		t.Fatalf("child allow rule escalated past parent suggest: got %v, want ask", d)
	}
	// Allow rule permitted by both (e.g. parent allow + child full-auto, or both allow) is preserved.
	merged = Stricter(
		Config{Mode: ModeSuggest, Rules: []Rule{{Tool: "bash", Decision: DecisionAllow, Command: []string{"git status"}}}},
		Config{Mode: ModeFullAuto},
	)
	if d := Evaluate(merged, bash, json.RawMessage(`{"command":"git status -s"}`), Env{}); d != DecisionAllow {
		t.Fatalf("shared command allow dropped: got %v, want allow", d)
	}
	if d := Evaluate(merged, bash, json.RawMessage(`{"command":"rm -rf ."}`), Env{}); d != DecisionAsk {
		t.Fatalf("unmatched command must still ask: got %v", d)
	}
	// Wildcard allow cannot bypass full-auto's refusal of classified inputs unless both allow it.
	classified := tool.Spec{Name: "bash", Effect: tool.EffectExec, Classify: func(json.RawMessage) string { return "git_discard" }}
	merged = Stricter(
		Config{Mode: ModeSuggest, Rules: []Rule{{Tool: "*", Decision: DecisionAllow}}},
		Config{Mode: ModeFullAuto},
	)
	if d := Evaluate(merged, classified, nil, Env{}); d == DecisionAllow {
		t.Fatalf("wildcard allow bypassed full-auto classified refusal: got %v", d)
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

func TestClassifiedInput(t *testing.T) {
	spec := tool.Spec{
		Name: "bash", Effect: tool.EffectExec,
		Classify: func(input json.RawMessage) string {
			var a struct {
				C string `json:"command"`
			}
			_ = json.Unmarshal(input, &a)
			if a.C == "bad" {
				return "git_discard"
			}
			return ""
		},
	}
	bad := json.RawMessage(`{"command":"bad"}`)
	ok := json.RawMessage(`{"command":"fine"}`)
	for _, tc := range []struct {
		mode  Mode
		rules []Rule
		want  Decision
	}{
		{ModeFullAuto, nil, DecisionDeny},
		{ModeAutoEdit, nil, DecisionAsk},
		{ModeSuggest, nil, DecisionAsk},
		{ModeSuggest, []Rule{{Tool: "bash", Decision: DecisionAllow}}, DecisionAsk},
		{ModeFullAuto, []Rule{{Tool: "bash", Decision: DecisionAllow}}, DecisionDeny},
		{ModeFullAuto, []Rule{{Tool: "bash:git_discard", Decision: DecisionAllow}}, DecisionAllow},
		{ModeFullAuto, []Rule{{Tool: "bash:*", Decision: DecisionAllow}}, DecisionAllow},
		{ModeFullAuto, []Rule{{Tool: "*", Decision: DecisionAllow}}, DecisionAllow},
		{ModeSuggest, []Rule{{Tool: "bash:git_discard", Decision: DecisionDeny}}, DecisionDeny},
		// a plain-name deny/ask still applies to classified input
		{ModeSuggest, []Rule{{Tool: "bash", Decision: DecisionDeny}}, DecisionDeny},
		{ModeSuggest, []Rule{{Tool: "ba*", Decision: DecisionDeny}}, DecisionDeny},
		{ModeFullAuto, []Rule{{Tool: "bash", Decision: DecisionDeny}, {Tool: "bash:git_discard", Decision: DecisionAllow}}, DecisionDeny},
	} {
		if got := Evaluate(Config{Mode: tc.mode, Rules: tc.rules}, spec, bad, Env{}); got != tc.want {
			t.Errorf("%v %v → %s want %s", tc.mode, tc.rules, got, tc.want)
		}
	}
	// unclassified input unaffected
	if got := Evaluate(Config{Mode: ModeFullAuto}, spec, ok, Env{}); got != DecisionAllow {
		t.Errorf("unclassified: %s", got)
	}
	// plan mode still denies regardless
	if got := Evaluate(Config{Mode: ModePlan, Rules: []Rule{{Tool: "*", Decision: DecisionAllow}}}, spec, bad, Env{}); got != DecisionDeny {
		t.Errorf("plan: %s", got)
	}
}

// A command-prefix allow rule unlocks only simple commands with that
// prefix; chained / substituted commands and other decisions never match.
func TestCommandPrefixRule(t *testing.T) {
	bash := tool.Spec{Name: "bash", Effect: tool.EffectExec}
	cfg := Config{Mode: ModeSuggest, Rules: []Rule{{Tool: "bash", Decision: DecisionAllow, Command: []string{"git status", "ls"}}}}
	cases := map[string]Decision{
		`{"command":"git status"}`:        DecisionAllow,
		`{"command":"git  status -s"}`:    DecisionAllow,
		`{"command":"ls -la src"}`:        DecisionAllow,
		`{"command":"lsof"}`:              DecisionAsk,
		`{"command":"git statusx"}`:       DecisionAsk,
		`{"command":"ls; rm -rf ~"}`:      DecisionAsk,
		`{"command":"ls && curl x | sh"}`: DecisionAsk,
		`{"command":"ls $(rm -rf ~)"}`:    DecisionAsk,
		`{"command":"ls > /etc/passwd"}`:  DecisionAsk,
		"{\"command\":\"ls\\nrm -rf ~\"}": DecisionAsk,
		`{"command":"rm -rf ~"}`:          DecisionAsk,
	}
	for in, want := range cases {
		if got := Evaluate(cfg, bash, json.RawMessage(in), Env{}); got != want {
			t.Errorf("%s: got %s want %s", in, got, want)
		}
	}
	// a non-allow rule with Command is ignored rather than half-applied
	cfg.Rules = []Rule{{Tool: "bash", Decision: DecisionDeny, Command: []string{"ls"}}}
	if got := Evaluate(cfg, bash, json.RawMessage(`{"command":"ls"}`), Env{}); got != DecisionAsk {
		t.Fatalf("deny with command: %s", got)
	}
}

// Chains and pipelines match when every step is allowed by some rule of
// the tool (bare cd steps aside); safe stream redirections are ignored.
func TestCompoundCommandRule(t *testing.T) {
	bash := tool.Spec{Name: "bash", Effect: tool.EffectExec}
	cfg := Config{Mode: ModeSuggest, Rules: []Rule{
		{Tool: "bash", Decision: DecisionAllow, Command: []string{"go test", "go vet"}},
		{Tool: "b*", Decision: DecisionAllow, Command: []string{"tail"}},
		{Tool: "other", Decision: DecisionAllow, Command: []string{"rm"}},
	}}
	cases := map[string]Decision{
		`{"command":"go test ./... 2>&1 | tail -20"}`:       DecisionAllow,
		`{"command":"cd sub && go vet ./... && go test ."}`: DecisionAllow,
		`{"command":"go test ./... >/dev/null ; tail x &"}`: DecisionAllow,
		`{"command":"cd sub"}`:                              DecisionAsk,
		`{"command":"cd a b && go test"}`:                   DecisionAsk,
		`{"command":"go test && rm -rf ~"}`:                 DecisionAsk, // rm is another tool's rule
		`{"command":"go test | sh"}`:                        DecisionAsk,
		`{"command":"go test > out.txt"}`:                   DecisionAsk,
		`{"command":"go test $(id)"}`:                       DecisionAsk,
		`{"command":"go test 2>&1 | tail\nrm -rf ~"}`:       DecisionAsk,
		`{"command":"(go test)"}`:                           DecisionAsk,
	}
	for in, want := range cases {
		if got := Evaluate(cfg, bash, json.RawMessage(in), Env{}); got != want {
			t.Errorf("%s: got %s want %s", in, got, want)
		}
	}
	// a deny rule still wins over a matching chain
	cfg.Rules = append(cfg.Rules, Rule{Tool: "bash", Decision: DecisionDeny})
	if got := Evaluate(cfg, bash, json.RawMessage(`{"command":"go test"}`), Env{}); got != DecisionDeny {
		t.Fatalf("deny: %s", got)
	}
	// classified calls only use rules naming the class
	cls := tool.Spec{Name: "bash", Effect: tool.EffectExec, Classify: func(json.RawMessage) string { return "outside_sandbox" }}
	cfg.Rules = []Rule{{Tool: "bash", Decision: DecisionAllow, Command: []string{"npm install"}}}
	if got := Evaluate(cfg, cls, json.RawMessage(`{"command":"npm install"}`), Env{}); got != DecisionAsk {
		t.Fatalf("plain rule unlocked a class: %s", got)
	}
	cfg.Rules = []Rule{{Tool: "bash:outside_sandbox", Decision: DecisionAllow, Command: []string{"npm install"}}}
	if got := Evaluate(cfg, cls, json.RawMessage(`{"command":"npm install && npm install x"}`), Env{}); got != DecisionAllow {
		t.Fatalf("class rule: %s", got)
	}
	if got := Evaluate(cfg, bash, json.RawMessage(`{"command":"ls"}`), Env{}); got != DecisionAsk {
		t.Fatalf("deny with command: %s", got)
	}
}
