package agentkit_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func names(mws []agentkit.Middleware) []string {
	var out []string
	for _, m := range mws {
		out = append(out, m.Name())
	}
	return out
}

func noop(name string) agentkit.Middleware {
	return agentkit.BeforeModel(name, func(context.Context, *agentkit.Context) error { return nil })
}

func TestStackOrdersByPhaseAndConstraints(t *testing.T) {
	guard := agentkit.WithPlacement(noop("guard"), agentkit.Placement{Phase: agentkit.PhaseGuard})
	tl := agentkit.WithPlacement(noop("tool_limit"), agentkit.Placement{Phase: agentkit.PhaseTool})
	retry := agentkit.WithPlacement(noop("retry"), agentkit.Placement{Phase: agentkit.PhaseTool, After: []string{"tool_limit"}})
	chain, err := agentkit.NewStack(noop("free"), retry, tl, guard).InsertAfter("guard", noop("audit")).Remove("free").Build()
	if err != nil {
		t.Fatal(err)
	}
	if got := names(chain); !slices.Equal(got, []string{"guard", "audit", "tool_limit", "retry"}) {
		t.Fatalf("order %v", got)
	}
	bad := agentkit.WithPlacement(noop("a"), agentkit.Placement{After: []string{"b"}})
	bad2 := agentkit.WithPlacement(noop("b"), agentkit.Placement{After: []string{"a"}})
	if _, err := agentkit.NewStack(bad, bad2).Build(); err == nil || !strings.Contains(err.Error(), "contradict") {
		t.Fatalf("cycle: %v", err)
	}
	if _, err := agentkit.NewStack(noop("x")).Replace("missing", noop("y")).Build(); err == nil {
		t.Fatal("unknown target accepted")
	}
}

type inert struct{}

func (inert) Name() string { return "inert" }

func TestDescribeAndLintChain(t *testing.T) {
	lim := agentkit.Restrict([]agentkit.Permission{agentkit.PermFinish}, agentkit.WithFailMode(noop("lim"), agentkit.FailOpen))
	info := agentkit.DescribeChain([]agentkit.Middleware{lim, inert{}, noop("lim")})
	e := info.Entries[0]
	if e.Name != "lim" || !slices.Equal(e.Hooks, []string{"before_model"}) || e.Fail != "open" || !e.Restricted || len(e.Permissions) != 1 {
		t.Fatalf("entry %+v", e)
	}
	if !strings.HasPrefix(info.Digest, "sha256:") || len(info.Warnings) != 2 {
		t.Fatalf("digest %s warnings %v", info.Digest, info.Warnings)
	}
}

func TestAgentChain(t *testing.T) {
	a, err := agentkit.New(fake.New(fake.Config{Steps: []fake.Step{text("ok")}}),
		agentkit.WithMiddleware(noop("first"), noop("second")))
	if err != nil {
		t.Fatal(err)
	}
	info := a.Chain()
	if len(info.Entries) != 2 || info.Entries[0].Name != "first" || info.Entries[1].Name != "second" {
		t.Fatalf("entries = %+v", info.Entries)
	}
	if !strings.HasPrefix(info.Digest, "sha256:") || len(info.Warnings) != 0 {
		t.Fatalf("digest=%s warnings=%v", info.Digest, info.Warnings)
	}
}

func TestFailModes(t *testing.T) {
	boom := errors.New("boom")
	failing := agentkit.BeforeModel("flaky", func(_ context.Context, c *agentkit.Context) error {
		c.JumpTo(agentkit.JumpEnd)
		return boom
	})
	panicky := agentkit.WrapModelCall("panicky", func(context.Context, *agentkit.ModelRequest, agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		panic("oops")
	})
	guard := agentkit.WrapToolCall("guard", func(context.Context, *agentkit.ToolCall, agentkit.ToolHandler) (tool.Result, error) {
		return tool.Result{}, boom
	})
	look := tool.Func(tool.Spec{Name: "look", Version: "1", Effect: tool.EffectReadOnly, Description: "look"},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("seen", false), nil })

	// open: errors and panics are noted, the run continues without them
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c", "look", `{}`}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(look), agentkit.WithMiddleware(
		agentkit.WithFailMode(failing, agentkit.FailOpen), agentkit.WithFailMode(panicky, agentkit.FailOpen), agentkit.WithFailMode(guard, agentkit.FailOpen)))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil || res.Text() != "done" || len(m.Requests()) != 2 {
		t.Fatalf("open: %q %v calls=%d", res.Text(), err, len(m.Requests()))
	}

	// default: a hook error fails the run, a panic too, a failing tool
	// guard withholds the call
	for _, mw := range []agentkit.Middleware{failing, panicky} {
		b, _ := agentkit.New(fake.New(fake.Config{Steps: []fake.Step{text("x")}}), agentkit.WithMiddleware(mw))
		if _, err := b.Run(ctx, "go"); err == nil || !strings.Contains(err.Error(), mw.Name()) {
			t.Fatalf("%s closed: %v", mw.Name(), err)
		}
	}
	var ran int
	look2 := tool.Func(tool.Spec{Name: "look", Version: "1", Effect: tool.EffectReadOnly, Description: "look"},
		func(context.Context, tool.Call) (tool.Result, error) {
			ran++
			return tool.TextResult("seen", false), nil
		})
	c, _ := agentkit.New(fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c", "look", `{}`}), text("done")}}),
		agentkit.WithTools(look2), agentkit.WithMiddleware(guard))
	if _, err := c.Run(ctx, "go"); err != nil || ran != 0 {
		t.Fatalf("closed guard: %v ran=%d", err, ran)
	}
}
