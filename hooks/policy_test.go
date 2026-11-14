package hooks

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func runner(t *testing.T, rules ...Rule) *PolicyRunner {
	t.Helper()
	effects := map[string]string{"read": "read_only", "send": "external_write", "sh": "exec"}
	pr, err := NewPolicyRunner(Policy{Rules: rules}, func(n string) string { return effects[n] })
	if err != nil {
		t.Fatal(err)
	}
	return pr
}

func pre(pr *PolicyRunner, tool, input string) PreOutcome {
	return pr.Pre(context.Background(), tool, json.RawMessage(input), "r", "t", "")
}

func post(pr *PolicyRunner, tool, input, text string) PostOutcome {
	return pr.Post(context.Background(), tool, json.RawMessage(input), "r", "t", "", text, false)
}

func TestPolicySelectorsAreAUnion(t *testing.T) {
	deny := func(r Rule) Rule { r.Event, r.Action = "pre", "deny"; return r }
	cases := []struct {
		name string
		rule Rule
		tool string
		hit  bool
	}{
		{"empty selector = every tool", deny(Rule{}), "read", true},
		{"glob hit", deny(Rule{Tools: []string{"se*"}}), "send", true},
		{"glob miss", deny(Rule{Tools: []string{"se*"}}), "read", false},
		{"effect hit", deny(Rule{Effects: []string{"external_write"}}), "send", true},
		{"effect miss", deny(Rule{Effects: []string{"external_write"}}), "read", false},
		{"glob OR effect (glob side)", deny(Rule{Tools: []string{"read"}, Effects: []string{"exec"}}), "read", true},
		{"glob OR effect (effect side)", deny(Rule{Tools: []string{"read"}, Effects: []string{"exec"}}), "sh", true},
		{"unknown effect never matches an effect rule", deny(Rule{Effects: []string{"exec"}}), "mystery", false},
		{"disabled rule is skipped", deny(Rule{Disabled: true}), "read", false},
	}
	for _, c := range cases {
		got := pre(runner(t, c.rule), c.tool, `{}`).Decision == DecDeny
		if got != c.hit {
			t.Errorf("%s: hit=%v want %v", c.name, got, c.hit)
		}
	}
}

func TestPolicyConditions(t *testing.T) {
	const in = `{"url":"https://a.b/c","n":5,"price":1.50,"flag":true,"items":[{"name":"x"}],"obj":{"k":1},"nil":null}`
	cases := []struct {
		field, op, val string
		want           bool
	}{
		{"input.url", "eq", "https://a.b/c", true},
		{"input.url", "ne", "https://a.b/c", false},
		{"input.url", "contains", "a.b", true},
		{"input.url", "not_contains", "a.b", false},
		{"input.url", "regex", `^https://`, true},
		{"input.url", "not_regex", `^http://`, true},
		{"input.n", "gt", "4", true},
		{"input.n", "gte", "5", true},
		{"input.n", "lt", "5", false},
		{"input.n", "lte", "5", true},
		{"input.price", "eq", "1.50", true}, // JSON text is kept, not re-formatted
		{"input.flag", "eq", "true", true},
		{"input.items.0.name", "eq", "x", true},
		{"input.items.1.name", "exists", "", false},
		{"input.obj", "eq", `{"k":1}`, true},
		{"input.zz", "exists", "", false},
		{"input.zz", "not_exists", "", true},
		{"input.nil", "exists", "", false},
		// a missing field makes every other operator false
		{"input.zz", "eq", "", false},
		{"input.zz", "ne", "x", false},
		{"input.zz", "not_contains", "x", false},
		{"input.zz", "not_regex", "x", false},
		{"input.url", "gt", "1", false}, // not numeric
	}
	for _, c := range cases {
		r := Rule{Event: "pre", Action: "deny", When: []Cond{{Field: c.field, Op: c.op, Value: c.val}}}
		if got := pre(runner(t, r), "read", in).Decision == DecDeny; got != c.want {
			t.Errorf("%s %s %q: got %v want %v", c.field, c.op, c.val, got, c.want)
		}
	}
	// all conditions must hold
	r := Rule{Event: "pre", Action: "deny", When: []Cond{{Field: "input.n", Op: "gt", Value: "1"}, {Field: "input.url", Op: "contains", Value: "nope"}}}
	if pre(runner(t, r), "read", in).Decision != DecNone {
		t.Error("AND of conditions: one failing condition must not match")
	}
}

func TestPolicyPreMergesStrictestWithFirstReason(t *testing.T) {
	pr := runner(t,
		Rule{Name: "soft", Event: "pre", Action: "ask", Message: "check with a human"},
		Rule{Name: "hard1", Event: "pre", Action: "deny", Message: "first deny"},
		Rule{Name: "hard2", Event: "pre", Action: "deny", Message: "second deny"},
		Rule{Name: "other tool", Event: "pre", Action: "deny", Tools: []string{"nothing"}},
	)
	o := pre(pr, "read", `{}`)
	if o.Decision != DecDeny || o.Reason != "first deny" {
		t.Fatalf("decision=%v reason=%q", o.Decision, o.Reason)
	}
	if len(o.Traces) != 3 || o.Traces[0].Matcher != "soft" || o.Traces[0].Decision != "ask" || o.Traces[1].Decision != "deny" {
		t.Fatalf("traces: %+v", o.Traces)
	}
	if o := pre(runner(t, Rule{Event: "pre", Action: "ask"}), "read", `{}`); o.Decision != DecAsk || o.Reason != "approval required by policy" {
		t.Fatalf("default ask reason: %+v", o)
	}
	if o := pre(runner(t, Rule{Event: "pre", Action: "deny"}), "read", `{}`); o.Reason != "blocked by policy" {
		t.Fatalf("default deny reason: %+v", o)
	}
}

func TestPolicyPostRewrites(t *testing.T) {
	t.Run("redact is literal and only reports real changes", func(t *testing.T) {
		pr := runner(t, Rule{Event: "post", Action: "redact", Pattern: `(\d{3})-(\d{4})`, Message: "<$1>"})
		o := post(pr, "read", `{}`, "call 555-1234 now")
		if o.Text == nil || *o.Text != "call <$1> now" || len(o.Traces) != 1 {
			t.Fatalf("%+v", o)
		}
		if o := post(pr, "read", `{}`, "nothing to hide"); o.Text != nil || len(o.Traces) != 0 {
			t.Fatalf("no match must be a no-op: %+v", o)
		}
		if o := post(runner(t, Rule{Event: "post", Action: "redact", Pattern: `secret`}), "read", `{}`, "a secret"); *o.Text != "a ***" {
			t.Fatalf("default replacement: %q", *o.Text)
		}
	})
	t.Run("truncate is rune safe", func(t *testing.T) {
		pr := runner(t, Rule{Event: "post", Action: "truncate", Max: 3})
		o := post(pr, "read", `{}`, "你好世界啊")
		if o.Text == nil || *o.Text != "你好世"+truncSuffix {
			t.Fatalf("%+v", o)
		}
		if o := post(pr, "read", `{}`, "你好"); o.Text != nil {
			t.Fatal("short text must be untouched")
		}
	})
	t.Run("append and error", func(t *testing.T) {
		o := post(runner(t,
			Rule{Event: "post", Action: "append", Message: "see policy"},
			Rule{Event: "post", Action: "error", Message: "rejected"},
		), "read", `{}`, "ok")
		if !o.IsError || o.Append != "[hook] see policy[hook] rejected" || o.Text != nil {
			t.Fatalf("%+v", o)
		}
		if o := post(runner(t, Rule{Event: "post", Action: "error"}), "read", `{}`, "x"); o.Append != "[hook] result rejected by policy" {
			t.Fatalf("default error text: %q", o.Append)
		}
	})
	t.Run("result conditions see the text as the previous rule left it", func(t *testing.T) {
		pr := runner(t,
			Rule{Name: "mask", Event: "post", Action: "redact", Pattern: `TOKEN-\w+`, Message: "[masked]"},
			Rule{Name: "still leaks", Event: "post", Action: "error", Message: "leak", When: []Cond{{Field: "result", Op: "contains", Value: "TOKEN-"}}},
		)
		o := post(pr, "read", `{}`, "x TOKEN-abc y")
		if o.IsError || o.Text == nil || *o.Text != "x [masked] y" {
			t.Fatalf("the second rule must not fire after the first masked the token: %+v", o)
		}
	})
	t.Run("pre rules never run on results and vice versa", func(t *testing.T) {
		pr := runner(t, Rule{Event: "pre", Action: "deny"}, Rule{Event: "post", Action: "append", Message: "n"})
		if o := post(pr, "read", `{}`, "x"); o.Append != "[hook] n" {
			t.Fatalf("%+v", o)
		}
		if o := pre(pr, "read", `{}`); o.Decision != DecDeny || len(o.Traces) != 1 {
			t.Fatalf("%+v", o)
		}
	})
}

func TestPolicyValidate(t *testing.T) {
	bad := []struct {
		name string
		rule Rule
		want string
	}{
		{"event", Rule{Event: "mid", Action: "deny"}, "event"},
		{"action for event", Rule{Event: "pre", Action: "redact", Pattern: "x"}, "action"},
		{"glob", Rule{Event: "pre", Action: "deny", Tools: []string{"[bad"}}, "glob"},
		{"effect", Rule{Event: "pre", Action: "deny", Effects: []string{"nuke"}}, "effects"},
		{"field", Rule{Event: "pre", Action: "deny", When: []Cond{{Field: "output.x", Op: "eq"}}}, "field"},
		{"result in pre", Rule{Event: "pre", Action: "deny", When: []Cond{{Field: "result", Op: "eq"}}}, "post"},
		{"operator", Rule{Event: "pre", Action: "deny", When: []Cond{{Field: "input.a", Op: "like"}}}, "operator"},
		{"cond regex", Rule{Event: "pre", Action: "deny", When: []Cond{{Field: "input.a", Op: "regex", Value: "("}}}, "regex"},
		{"cond regex too long", Rule{Event: "pre", Action: "deny", When: []Cond{{Field: "input.a", Op: "regex", Value: strings.Repeat("a", 501)}}}, "500"},
		{"numeric value", Rule{Event: "pre", Action: "deny", When: []Cond{{Field: "input.a", Op: "gt", Value: "abc"}}}, "number"},
		{"redact needs pattern", Rule{Event: "post", Action: "redact"}, "pattern"},
		{"redact bad pattern", Rule{Event: "post", Action: "redact", Pattern: "("}, "pattern"},
		{"truncate max", Rule{Event: "post", Action: "truncate", Max: 0}, "max"},
		{"append needs message", Rule{Event: "post", Action: "append"}, "message"},
		{"message too long", Rule{Event: "pre", Action: "deny", Message: strings.Repeat("字", 1025)}, "1024"},
	}
	for _, c := range bad {
		err := (Policy{Rules: []Rule{c.rule}}).Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "rule #1") {
			t.Errorf("%s: err=%v want mention of %q on rule 1", c.name, err, c.want)
		}
	}
	if err := (Policy{Rules: make([]Rule, 33)}).Validate(); err == nil || !strings.Contains(err.Error(), "32") {
		t.Errorf("too many rules: %v", err)
	}
	ok := Policy{Rules: []Rule{
		{Event: "pre", Action: "ask", Effects: []string{"external_write", "exec"}, Tools: []string{"api__*"},
			When: []Cond{{Field: "input.items.0.n", Op: "gte", Value: "10"}, {Field: "input.url", Op: "not_exists"}}},
		{Event: "post", Action: "truncate", Max: 2000, When: []Cond{{Field: "result", Op: "regex", Value: "x+"}}},
	}}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestParsePolicyIsStrict(t *testing.T) {
	if _, err := ParsePolicy([]byte(`{"rules":[{"event":"pre","action":"deny","unknown":1}]}`)); err == nil {
		t.Fatal("unknown field must be rejected")
	}
	if _, err := ParsePolicy([]byte(`{"rules":[{"event":"pre","action":"nope"}]}`)); err == nil {
		t.Fatal("invalid action must be rejected")
	}
	p, err := ParsePolicy([]byte(`{"rules":[{"id":"a","event":"pre","action":"deny","tools":["x"]}]}`))
	if err != nil || len(p.Rules) != 1 || p.Rules[0].ID != "a" {
		t.Fatalf("%+v %v", p, err)
	}
}
