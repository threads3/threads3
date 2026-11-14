package agentkit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/tool"
)

type userCtx struct{ ID string }

// Hooks, wrappers and tools see the invocation's context, the store and
// the agent's identity; model settings reach the request.
func TestRuntimeReachesHooksAndTools(t *testing.T) {
	st := kvstore.NewMemory(nil)
	remember := tool.Func(tool.Spec{Name: "remember", Version: "1", Effect: tool.EffectReadOnly, Description: "remember"},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			rt := agentkit.RuntimeOf(ctx)
			u, ok := agentkit.ContextAs[userCtx](ctx)
			if rt == nil || !ok || rt.Agent != "helper" {
				return tool.Result{}, fmt.Errorf("tool runtime %+v %v", rt, ok)
			}
			return tool.TextResult("ok", false), rt.Store.Put(ctx, []string{u.ID}, "pref", map[string]any{"tea": true})
		})
	var hookUser, wrapUser string
	before := agentkit.BeforeModel("who", func(_ context.Context, c *agentkit.Context) error {
		hookUser = c.Runtime.Context.(userCtx).ID
		return nil
	})
	wrap := agentkit.WrapModelCall("settings", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		wrapUser = r.Runtime.Context.(userCtx).ID
		cp := *r
		cp.Settings.MaxOutputTokens = 77
		return next(ctx, &cp)
	})
	temp := 0.2
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "remember", `{}`}), text("done")}})
	a, err := agentkit.New(m, agentkit.WithName("helper"), agentkit.WithTools(remember), agentkit.WithStore(st),
		agentkit.WithModelSettings(agentkit.ModelSettings{Temperature: &temp}), agentkit.WithMiddleware(before, wrap))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agentkit.Prompt("hi"), agentkit.WithContext(userCtx{ID: "alice"}))
	if err != nil || res.Text() != "done" {
		t.Fatalf("%q %v", res.Text(), err)
	}
	if hookUser != "alice" || wrapUser != "alice" {
		t.Fatalf("hook saw %q, wrapper saw %q", hookUser, wrapUser)
	}
	if _, err := st.Get(ctx, []string{"alice"}, "pref"); err != nil {
		t.Fatalf("tool store write: %v", err)
	}
	req := m.Requests()[0]
	if req.MaxOutputTokens != 77 || req.Temperature == nil || *req.Temperature != 0.2 {
		t.Fatalf("settings: max=%d temp=%v", req.MaxOutputTokens, req.Temperature)
	}
}

// A wrap_model_call may end the loop with its reply (ModelResponse.Jump).
func TestWrapModelCallJumpsToEnd(t *testing.T) {
	var toolRuns int
	never := tool.Func(tool.Spec{Name: "never", Version: "1", Effect: tool.EffectReadOnly, Description: "never"},
		func(context.Context, tool.Call) (tool.Result, error) {
			toolRuns++
			return tool.TextResult("", false), nil
		})
	stop := agentkit.WrapModelCall("stop", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		resp, err := next(ctx, r)
		if err != nil {
			return nil, err
		}
		resp.Jump = agentkit.JumpEnd
		return resp, nil
	})
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c1", "never", `{}`})}})
	a, _ := agentkit.New(m, agentkit.WithTools(never), agentkit.WithMiddleware(stop))
	if _, err := a.Invoke(ctx, "", agentkit.Prompt("hi")); err != nil || toolRuns != 0 || len(m.Requests()) != 1 {
		t.Fatalf("err=%v toolRuns=%d calls=%d", err, toolRuns, len(m.Requests()))
	}
}

// A runtime prompt provider builds its section from the invocation's
// context and store; Restrict and placement wrappers keep it.
func TestDynamicPromptForSeesRuntime(t *testing.T) {
	st := kvstore.NewMemory(nil)
	if err := st.Put(ctx, []string{"alice"}, "lang", map[string]any{"value": "French"}); err != nil {
		t.Fatal(err)
	}
	prompt := agentkit.DynamicPromptFor("locale", func(ctx context.Context, _ kernel.State, rt *agentkit.Runtime) string {
		u, _ := rt.Context.(userCtx)
		it, err := rt.Store.Get(ctx, []string{u.ID}, "lang")
		var v struct{ Value string }
		if err != nil || json.Unmarshal(it.Value, &v) != nil {
			return "user " + u.ID
		}
		return fmt.Sprintf("user %s speaks %s", u.ID, v.Value)
	})
	for _, mw := range []agentkit.Middleware{prompt, agentkit.Restrict(nil, prompt), agentkit.WithPlacement(prompt, agentkit.Placement{Phase: agentkit.PhaseObserve})} {
		m := fake.New(fake.Config{Steps: []fake.Step{text("bonjour")}})
		a, err := agentkit.New(m, agentkit.WithStore(st), agentkit.WithMiddleware(mw))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Invoke(ctx, "", agentkit.Prompt("hi"), agentkit.WithContext(userCtx{ID: "alice"})); err != nil {
			t.Fatal(err)
		}
		if sys := m.Requests()[0].System; sys != "user alice speaks French" {
			t.Fatalf("%T: system = %q", mw, sys)
		}
	}
}
