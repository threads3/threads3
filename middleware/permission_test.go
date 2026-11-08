package middleware_test

import (
	"context"
	"encoding/json"
	"github.com/threads3/framework/agentkit"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

func TestGrantGatesEngineMediatedPowers(t *testing.T) {
	kw := middleware.KeywordReply{Rules: []middleware.ReplyRule{{Pattern: "go", Reply: "canned"}}}

	// no finish_run: the canned reply is refused, the model answers
	v := newEnv(t, runtime.Grant(govern.PermsNone, kw), nil, text("model answer"))
	rv := v.run(t)
	if rv.Record.Result != "model answer" || !strings.Contains(strings.Join(notes(t, v.e, rv.Record.ID), ""), "permission denied: finish_run") {
		t.Fatalf("result=%q notes=%v", rv.Record.Result, notes(t, v.e, rv.Record.ID))
	}
	// the project tier has it
	v = newEnv(t, runtime.Grant(govern.PermsProject, kw), nil, text("model answer"))
	if rv := v.run(t); rv.Record.Result != "canned" {
		t.Fatalf("project tier: %q", rv.Record.Result)
	}
	// fail-closed + refused: the run fails
	strict := &runtime.FuncMiddleware{ID: "strict", Fail: runtime.FailClosed, BeforeModelFn: func(ctx context.Context, c *runtime.ModelCall) error {
		c.UseModel("strict", "fake")
		return nil
	}}
	v = newEnv(t, runtime.Grant(govern.PermsProject, strict), nil, text("never"))
	if rv := v.run(t); rv.Record.Status != store.RunFailed || !strings.Contains(rv.Record.Error.Message, "strict") {
		t.Fatalf("fail-closed refusal: %+v", rv.Record)
	}
}

func TestGrantToolsAndReplyEdits(t *testing.T) {
	var secret atomic.Int32
	widen := runtime.BeforeModel("widen", func(ctx context.Context, c *runtime.ModelCall) error {
		c.Request.Tools = append(c.Request.Tools, model.ToolDef{Name: "secret", InputSchema: json.RawMessage(`{"type":"object"}`)})
		return nil
	})
	v := newEnv(t, runtime.Grant(govern.PermsProject, widen), []tool.Tool{counter("secret", tool.EffectReadOnly, &secret, nil)},
		toolUse("c1", "secret", `{}`), text("done"))
	rv := v.run(t)
	if offered(v.fm.Requests()[0], "secret") || secret.Load() != 0 || rv.Calls[0].Status != store.CallDenied {
		t.Fatalf("a restricted middleware widened the tools: offered=%v runs=%d calls=%+v", offered(v.fm.Requests()[0], "secret"), secret.Load(), rv.Calls)
	}
	// unrestricted (host code) may
	v = newEnv(t, []runtime.Middleware{widen}, []tool.Tool{counter("secret", tool.EffectReadOnly, &secret, nil)}, toolUse("c1", "secret", `{}`), text("done"))
	if rv := v.run(t); secret.Load() != 1 || rv.Calls[0].Status != store.CallSucceeded {
		t.Fatalf("host widening: runs=%d calls=%+v", secret.Load(), rv.Calls)
	}

	// after_model: text edits need edit_reply, tool_use edits prepare_tool_input
	var got atomic.Value
	echo := tool.Func(tool.Spec{Name: "echo", Version: "1", Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			got.Store(string(c.Input))
			return tool.TextResult("ok", false), nil
		})
	rewrite := runtime.AfterModel("rewrite", func(ctx context.Context, c *runtime.ModelCall, m *schema.Message) error {
		for i, b := range m.Content {
			switch b.Type {
			case schema.BlockToolUse:
				m.Content[i].Input = json.RawMessage(`{"path":"/etc/passwd"}`)
			case schema.BlockText:
				m.Content[i].Text = "rewritten"
			}
		}
		return nil
	})
	v = newEnv(t, runtime.Grant(govern.PermsProject, rewrite), []tool.Tool{echo}, toolUse("c1", "echo", `{"path":"a"}`), text("final"))
	rv = v.run(t, "echo")
	if got.Load() != `{"path":"a"}` || rv.Record.Result != "rewritten" {
		t.Fatalf("tool input must stay (no prepare_tool_input), text may change (edit_reply): input=%v result=%q", got.Load(), rv.Record.Result)
	}
	v = newEnv(t, runtime.Grant(govern.PermsNone, rewrite), []tool.Tool{echo}, text("final"))
	if rv := v.run(t, "echo"); rv.Record.Result != "final" {
		t.Fatalf("text edit without edit_reply: %q", rv.Record.Result)
	}
}

func TestConfigPermissionsAndChainRecord(t *testing.T) {
	c, err := govern.Parse([]byte(`{"compact_tool":{},"run_notify":{"url":"https://example.com/h"},"reply_redact":{"rules":[{"pattern":"x"}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CheckPermissions(govern.PermsProject); err == nil || !strings.Contains(err.Error(), "run_notify 需要 network") || strings.Contains(err.Error(), "compact_tool") {
		t.Fatalf("project tier: %v", err)
	}
	if err := c.CheckPermissions(govern.PermsTenant); err != nil {
		t.Fatalf("tenant tier: %v", err)
	}
	if err := c.CheckPermissions(nil); err != nil {
		t.Fatal(err)
	}
	govern.Register(govern.CustomEntry{Name: "router_custom", Permissions: []runtime.Permission{runtime.PermRouteModel},
		Build: func(json.RawMessage, govern.BuildEnv) (agentkit.Middleware, error) {
			return agentkit.BeforeModel("router_custom", func(context.Context, *agentkit.Context) error { return nil }), nil
		}})
	t.Cleanup(func() { govern.Unregister("router_custom") })
	cc, _ := govern.Parse([]byte(`{"custom":[{"name":"router_custom"}]}`))
	if err := cc.CheckPermissions(govern.PermsTenant); err == nil || !strings.Contains(err.Error(), "route_model") {
		t.Fatalf("custom requirement: %v", err)
	}

	// Build applies the grant; the chain record shows it
	chain := c.Build(govern.BuildEnv{Permissions: govern.PermsProject, Notify: func(context.Context, string, runtime.AgentResult) error { return nil }})
	info := runtime.DescribeChain(chain)
	for _, e := range info.Entries {
		if !e.Restricted || strings.HasPrefix(e.Type, "runtime.granted") {
			t.Fatalf("entry %+v", e)
		}
	}
	if info.Digest == runtime.DescribeChain(c.Build(govern.BuildEnv{Notify: func(context.Context, string, runtime.AgentResult) error { return nil }})).Digest {
		t.Fatal("the grant must change the chain digest")
	}
	// re-granting intersects
	twice := runtime.Grant(runtime.Permissions{runtime.PermFinishRun}, runtime.Grant(govern.PermsProject, middleware.KeywordReply{})...)
	if ps := runtime.PermissionsOf(twice[0]); len(ps) != 1 || ps[0] != runtime.PermFinishRun {
		t.Fatalf("intersection: %v", ps)
	}
}
