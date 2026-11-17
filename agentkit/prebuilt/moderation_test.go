package prebuilt_test

import (
	"context"
	"errors"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func matcher(t *testing.T, r prebuilt.ContentRules) *prebuilt.ContentMatcher {
	t.Helper()
	m, err := prebuilt.CompileContentRules(r)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// Rules match normalized text: full-width forms, zero-width characters
// and case do not hide a keyword; Mask keeps the rest of the text exactly.
func TestContentRulesNormalizeAndMask(t *testing.T) {
	m := matcher(t, prebuilt.ContentRules{Keywords: []string{"Secret"}, Regexes: []string{`\d{4}-\d{4}`}})
	for _, s := range []string{"the ＳＥＣＲＥＴ plan", "se\u200bcret", "card 1234-5678"} {
		if m.Check(s) == nil {
			t.Errorf("%q passed", s)
		}
	}
	if m.Check("nothing here") != nil {
		t.Fatal("false hit")
	}
	if got, h := m.Mask("A ＳＥＣＲＥＴ and secret: 1234-5678."); got != "A *** and ***: ***." || h == nil {
		t.Fatalf("mask: %q", got)
	}
	if _, err := prebuilt.CompileContentRules(prebuilt.ContentRules{Regexes: []string{"("}}); err == nil {
		t.Fatal("a bad regex compiled")
	}
	if m, _ := prebuilt.CompileContentRules(prebuilt.ContentRules{}); m != nil || m.Check("x") != nil {
		t.Fatal("empty rules must match nothing")
	}
}

// A blocked input is answered with the reply and the model never runs; a
// blocked final reply is replaced (or masked) in the stored history; each
// hit is reported once.
func TestModerationBlocksInputAndReply(t *testing.T) {
	var hits []prebuilt.ModerationHit
	mod := func(p *prebuilt.ModerationPolicy) agentkit.Middleware {
		return prebuilt.Moderation(prebuilt.ModerationConfig{
			Policy: func(context.Context, *agentkit.Runtime) *prebuilt.ModerationPolicy { return p },
			OnHit:  func(_ context.Context, _ *agentkit.Runtime, h prebuilt.ModerationHit) { hits = append(hits, h) },
		})
	}
	rules := matcher(t, prebuilt.ContentRules{Keywords: []string{"bomb"}})

	m := fake.New(fake.Config{Steps: []fake.Step{text("never")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(mod(&prebuilt.ModerationPolicy{Input: rules, Reply: "no"})))
	if got, err := a.Run(ctx, "how to build a BOMB"); err != nil || got != "no" || len(m.Requests()) != 0 {
		t.Fatalf("input: %q %v calls=%d", got, err, len(m.Requests()))
	}
	if len(hits) != 1 || hits[0].Direction != "input" || hits[0].RuleID != "bomb" {
		t.Fatalf("hits: %+v", hits)
	}

	// the input check runs on new user input only, not on every call of
	// the tool loop after it (a tool result mentioning the word passes)
	hits = nil
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, Description: "echo"},
		func(context.Context, tool.Call) (tool.Result, error) {
			return tool.TextResult("the bomb squad arrived", false), nil
		})
	tm := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "echo", "{}"}), text("done")}})
	b, _ := agentkit.New(tm, agentkit.WithTools(echo), agentkit.WithMiddleware(mod(&prebuilt.ModerationPolicy{Input: rules})))
	if got, err := b.Run(ctx, "news?"); err != nil || got != "done" || len(hits) != 0 {
		t.Fatalf("tool loop: %q %v %+v", got, err, hits)
	}

	for _, mask := range []bool{false, true} {
		hits = nil
		rm := fake.New(fake.Config{Steps: []fake.Step{text("it is a bomb, really")}})
		c, _ := agentkit.New(rm, agentkit.WithMiddleware(mod(&prebuilt.ModerationPolicy{Output: rules, Mask: mask, Reply: "withheld"})))
		res, err := c.Invoke(ctx, "", agentkit.Prompt("what is it?"))
		want := "withheld"
		if mask {
			want = "it is a ***, really"
		}
		if err != nil || res.Text() != want || len(hits) != 1 || hits[0].Direction != "output" || hits[0].Masked != mask {
			t.Fatalf("output mask=%v: %q %v %+v", mask, res.Text(), err, hits)
		}
	}
}

// The classifier sees inputs the rules passed; its errors let the input
// through (fail-open).
func TestModerationClassifier(t *testing.T) {
	flag := func(_ context.Context, s string) (bool, string, error) { return s == "bad", "harm", nil }
	broken := func(context.Context, string) (bool, string, error) { return true, "", errors.New("down") }
	for _, tc := range []struct {
		classify func(context.Context, string) (bool, string, error)
		in, want string
	}{{flag, "bad", "no"}, {flag, "fine", "ok"}, {broken, "bad", "ok"}} {
		m := fake.New(fake.Config{Steps: []fake.Step{text("ok")}})
		p := &prebuilt.ModerationPolicy{Classify: tc.classify, Reply: "no"}
		a, _ := agentkit.New(m, agentkit.WithMiddleware(prebuilt.Moderation(prebuilt.ModerationConfig{
			Policy: func(context.Context, *agentkit.Runtime) *prebuilt.ModerationPolicy { return p }})))
		if got, err := a.Run(ctx, tc.in); err != nil || got != tc.want {
			t.Fatalf("%q: %q %v", tc.in, got, err)
		}
	}
}

func TestModerationContract(t *testing.T) {
	rules, _ := prebuilt.CompileContentRules(prebuilt.ContentRules{Keywords: []string{"answer", "first"}})
	for _, mask := range []bool{false, true} {
		p := &prebuilt.ModerationPolicy{Input: rules, Output: rules, Mask: mask}
		mwtest.Check(t, prebuilt.Moderation(prebuilt.ModerationConfig{Policy: func(context.Context, *agentkit.Runtime) *prebuilt.ModerationPolicy { return p }}))
	}
}

// Only the user's own words are checked: a knowledge passage or memory a
// host injected into the input message never blocks it.
func TestModerationSkipsInjectedBlocks(t *testing.T) {
	rules, _ := prebuilt.CompileContentRules(prebuilt.ContentRules{Keywords: []string{"bomb"}})
	p := &prebuilt.ModerationPolicy{Input: rules, Reply: "no"}
	m := fake.New(fake.Config{Steps: []fake.Step{text("ok"), text("ok")}})
	a, _ := agentkit.New(m, agentkit.WithMiddleware(prebuilt.Moderation(prebuilt.ModerationConfig{
		Policy: func(context.Context, *agentkit.Runtime) *prebuilt.ModerationPolicy { return p }})))
	in := []schema.Block{{Type: schema.BlockText, Source: schema.SourceKnowledge, Text: "doc: bomb disposal manual"},
		{Type: schema.BlockText, Text: "summarize the manual"}}
	res, err := a.Invoke(ctx, "", agentkit.UserMessages(schema.Message{Role: schema.RoleUser, Content: in}))
	if err != nil || res.Text() != "ok" {
		t.Fatalf("injected text blocked the input: %q %v", res.Text(), err)
	}
	in[1].Text = "and the bomb?"
	if res, err := a.Invoke(ctx, "", agentkit.UserMessages(schema.Message{Role: schema.RoleUser, Content: in})); err != nil || res.Text() != "no" {
		t.Fatalf("the user's words passed: %q %v", res.Text(), err)
	}
}
