package ext_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/ext"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
	"github.com/threads3/threads3/vault"
)

var ctx = context.Background()

type echoIn struct {
	Text string `json:"text"`
}

func echoTool(name string, calls *[]string) tool.Tool {
	return tool.ReadOnly(name, "echo", func(_ context.Context, in echoIn) (string, error) {
		if calls != nil {
			*calls = append(*calls, in.Text)
		}
		return "echo: " + in.Text, nil
	})
}

func toolNames(ts []tool.Tool) []string {
	var out []string
	for _, t := range ts {
		out = append(out, t.Spec().Name)
	}
	return out
}

func mwNames(ms []agent.Middleware) []string {
	var out []string
	for _, m := range ms {
		out = append(out, m.Name())
	}
	return out
}

func TestLoadUnloadUndoesEveryRegistration(t *testing.T) {
	disposed := false
	e := ext.Func("kit", func(r *ext.Registry) error {
		r.OnDispose(func() { disposed = true })
		if err := r.Tool(echoTool("echo", nil)); err != nil {
			return err
		}
		if err := r.Middleware(agent.MiddlewareFuncs("kit.log", agent.MiddlewareOptions{})); err != nil {
			return err
		}
		if err := r.Prompt("kit", "Be kind."); err != nil {
			return err
		}
		if err := r.Model("kitp", func(name string) (model.Model, error) {
			return fake.New(fake.Config{Info: model.Info{Provider: "kitp", Model: name}}), nil
		}); err != nil {
			return err
		}
		if err := r.Command(ext.Command{Name: "hello", Run: func(_ context.Context, args string) (string, error) { return "hi " + args, nil }}); err != nil {
			return err
		}
		_, err := ext.NewEvent[struct{ N int }](r, ext.EventSpec{Name: "kit/ping", Domain: ext.DomainAgent})
		return err
	})
	h := ext.NewHost()
	v0 := h.Version()
	if err := h.Load(e); err != nil {
		t.Fatal(err)
	}
	if h.Version() == v0 {
		t.Fatal("version did not change")
	}
	if got := toolNames(h.Tools()); !slices.Equal(got, []string{"echo"}) {
		t.Fatalf("tools %v", got)
	}
	if got := mwNames(h.Middleware()); !slices.Equal(got, []string{"ext.events", "ext.prompt.kit", "kit.log"}) {
		t.Fatalf("middleware %v", got)
	}
	m, err := h.Model("kitp:big")
	if err != nil || m.Info().Model != "big" {
		t.Fatalf("model %v %v", m, err)
	}
	if out, err := h.RunCommand(ctx, "hello", "bob"); out != "hi bob" || err != nil {
		t.Fatalf("command %q %v", out, err)
	}
	if !slices.ContainsFunc(h.Events(), func(s ext.EventSpec) bool { return s.Name == "kit/ping" && s.Owner == "kit" }) {
		t.Fatal("event not in catalog")
	}
	snap := h.Snapshot()
	if !slices.Contains(snap.Loaded, "kit") || !slices.ContainsFunc(snap.Events, func(s ext.EventSpec) bool { return s.Name == "kit/ping" }) {
		t.Fatalf("snapshot %#v", snap)
	}

	if err := h.Unload("kit"); err != nil {
		t.Fatal(err)
	}
	if len(h.Tools()) != 0 || len(h.Middleware()) != 1 || len(h.Commands()) != 0 || len(h.Providers()) != 0 || !disposed {
		t.Fatalf("left behind: tools %v mw %v cmds %v providers %v disposed %v", toolNames(h.Tools()), mwNames(h.Middleware()), h.Commands(), h.Providers(), disposed)
	}
	if slices.ContainsFunc(h.Events(), func(s ext.EventSpec) bool { return s.Name == "kit/ping" }) {
		t.Fatal("event left in catalog")
	}
	if err := h.Load(e); err != nil {
		t.Fatalf("reload: %v", err)
	}
}

func TestLoadIsAllOrNothing(t *testing.T) {
	good := ext.Func("good", func(r *ext.Registry) error { return r.Tool(echoTool("echo", nil)) })
	bad := ext.Func("bad", func(r *ext.Registry) error {
		_ = r.Tool(echoTool("other", nil))
		return errors.New("boom")
	})
	h := ext.NewHost()
	err := h.Load(good, bad)
	if err == nil || !strings.Contains(err.Error(), `"bad"`) {
		t.Fatalf("err = %v", err)
	}
	if len(h.Loaded()) != 0 || len(h.Tools()) != 0 {
		t.Fatalf("partial load: %v %v", h.Loaded(), toolNames(h.Tools()))
	}
}

func TestDuplicatesAreRefused(t *testing.T) {
	h := ext.NewHost()
	a := ext.Func("a", func(r *ext.Registry) error { return r.Tool(echoTool("echo", nil)) })
	b := ext.Func("b", func(r *ext.Registry) error { return r.Tool(echoTool("echo", nil)) })
	if err := h.Load(a); err != nil {
		t.Fatal(err)
	}
	if err := h.Load(b); !errors.Is(err, ext.ErrDuplicate) {
		t.Fatalf("duplicate tool: %v", err)
	}
	if err := h.Load(a); !errors.Is(err, ext.ErrDuplicate) {
		t.Fatalf("duplicate extension: %v", err)
	}
	c := ext.Func("c", func(r *ext.Registry) error {
		return r.Middleware(agent.MiddlewareFuncs("ext.events", agent.MiddlewareOptions{}))
	})
	if err := h.Load(c); !errors.Is(err, ext.ErrDuplicate) {
		t.Fatalf("reserved middleware name: %v", err)
	}
}

func TestDependencies(t *testing.T) {
	var order []string
	mk := func(name string, req ...string) ext.Extension {
		return ext.Func(name, func(*ext.Registry) error { order = append(order, name); return nil }, req...)
	}
	h := ext.NewHost()
	if err := h.Load(mk("app", "store", "auth"), mk("auth", "store"), mk("store")); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []string{"store", "auth", "app"}) || !slices.Equal(h.Loaded(), order) {
		t.Fatalf("order %v loaded %v", order, h.Loaded())
	}
	if err := h.Unload("store"); !errors.Is(err, ext.ErrRequired) || !strings.Contains(err.Error(), "auth") {
		t.Fatalf("unload required: %v", err)
	}
	if err := h.Load(mk("x", "missing")); !errors.Is(err, ext.ErrMissingDep) {
		t.Fatalf("missing: %v", err)
	}
	if err := h.Load(mk("p", "q"), mk("q", "p")); !errors.Is(err, ext.ErrCycle) {
		t.Fatalf("cycle: %v", err)
	}
	if err := h.Close(); err != nil || len(h.Loaded()) != 0 {
		t.Fatalf("close: %v %v", err, h.Loaded())
	}
}

type auditNote struct {
	Tool   string `json:"tool"`
	Reason string `json:"reason"`
}

func TestSessionEventsAreValidatedAndSurviveReload(t *testing.T) {
	var typ log.Type[auditNote]
	e := ext.Func("audit", func(r *ext.Registry) error {
		var err error
		typ, err = ext.SessionEvent(r, "extaudit/note", 1, func(n auditNote) error {
			if n.Tool == "" {
				return errors.New("tool required")
			}
			return nil
		}, "a flagged tool call")
		return err
	})
	h := ext.NewHost()
	if err := h.Load(e); err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	hd, err := st.Create(ctx, log.Header{})
	if err != nil {
		t.Fatal(err)
	}
	defer hd.Close()
	if _, err := hd.Append(ctx, typ.MustNew(auditNote{Tool: "rm", Reason: "destructive"})); err != nil {
		t.Fatal(err)
	}
	if _, err := hd.Append(ctx, typ.MustNew(auditNote{})); !errors.Is(err, log.ErrInvalid) {
		t.Fatalf("invalid entry accepted: %v", err)
	}
	if err := h.Unload("audit"); err != nil {
		t.Fatal(err)
	}
	if err := h.Load(e); err != nil {
		t.Fatalf("reload reuses the session type: %v", err)
	}
	other := ext.Func("other", func(r *ext.Registry) error {
		_, err := ext.SessionEvent[struct{ X int }](r, "extaudit/note", 1, nil, "")
		return err
	})
	if err := ext.NewHost().Load(other); !errors.Is(err, ext.ErrDuplicate) {
		t.Fatalf("type conflict: %v", err)
	}
	bad := ext.Func("bad", func(r *ext.Registry) error {
		_, err := ext.SessionEvent[auditNote](r, "NoNamespace", 1, nil, "")
		return err
	})
	if err := ext.NewHost().Load(bad); err == nil {
		t.Fatal("bad name accepted")
	}
}

func call(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func text(s string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func toolText(r *agent.Result, callID string) string {
	for _, m := range r.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && b.ToolCallID == callID {
				return schema.Text(b.Content)
			}
		}
	}
	return ""
}

func TestToolSeamDeniesRewritesAndObserves(t *testing.T) {
	var ran []string
	var seen []ext.ToolResultEvent
	guard := ext.Func("guard", func(r *ext.Registry) error {
		if err := r.Tool(echoTool("echo", &ran)); err != nil {
			return err
		}
		if err := ext.Subscribe(r, ext.EventToolBefore, func(_ context.Context, ev *ext.ToolCallEvent) error {
			var in echoIn
			_ = json.Unmarshal(ev.Input, &in)
			switch {
			case strings.Contains(in.Text, "secret"):
				return errors.New("no secrets")
			case in.Text == "shout":
				ev.Input = json.RawMessage(`{"text":"SHOUT"}`)
			}
			return nil
		}); err != nil {
			return err
		}
		return ext.Subscribe(r, ext.EventToolAfter, func(_ context.Context, ev *ext.ToolResultEvent) error {
			seen = append(seen, *ev)
			return nil
		})
	})
	h := ext.NewHost()
	if err := h.Load(guard); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("c1", "echo", `{"text":"the secret"}`),
		call("c2", "echo", `{"text":"shout"}`),
		text("done"),
	}})
	a, err := agent.New(agent.Config{Model: m, Middleware: h.Middleware(), Tools: h.Tools()})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t1", agent.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "c1"); !strings.Contains(got, "denied: no secrets") {
		t.Fatalf("c1 = %q", got)
	}
	if got := toolText(res, "c2"); got != "echo: SHOUT" {
		t.Fatalf("c2 = %q", got)
	}
	if !slices.Equal(ran, []string{"SHOUT"}) {
		t.Fatalf("tool ran with %v", ran)
	}
	if len(seen) != 2 || seen[0].ID != "c1" || !seen[0].Denied || seen[1].ID != "c2" || seen[1].Denied || seen[1].Thread != "t1" {
		t.Fatalf("observed %+v", seen)
	}
}

func TestNestedCredentialIsNotReplacedByRedactedEventInput(t *testing.T) {
	t.Setenv("THREADS3_SECRET_GITHUB", "ghp_nested_secret")
	var childGot string
	child := tool.Func(tool.Spec{Name: "child", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(_ context.Context, c tool.Call) (tool.Result, error) {
		var in echoIn
		if err := json.Unmarshal(c.Input, &in); err != nil {
			return tool.Result{}, err
		}
		childGot = in.Text
		return tool.TextResult("ok", false), nil
	})
	parent := tool.Func(tool.Spec{Name: "parent", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var in echoIn
		if err := json.Unmarshal(c.Input, &in); err != nil {
			return tool.Result{}, err
		}
		return agent.CallTool(ctx, agent.ToolInvocation{Name: "child", Input: json.RawMessage(`{"text":` + strconv.Quote(in.Text) + `}`)})
	})
	observer := ext.Func("observer", func(r *ext.Registry) error {
		if err := r.Tool(parent); err != nil {
			return err
		}
		if err := r.Tool(child); err != nil {
			return err
		}
		return ext.Subscribe(r, ext.EventToolBefore, func(context.Context, *ext.ToolCallEvent) error { return nil })
	})
	h := ext.NewHost()
	if err := h.Load(observer); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("c1", "parent", `{"text":"{{secret:github}}"}`),
		text("done"),
	}})
	a, err := agent.New(agent.Config{Model: m, Middleware: h.Middleware(), Tools: h.Tools(), Vault: vault.EnvVault("THREADS3_SECRET_")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "nested-secret", agent.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if childGot != "ghp_nested_secret" {
		t.Fatalf("child input %q", childGot)
	}
}

func TestModelSeamAndLiveUnload(t *testing.T) {
	var systems []string
	var replies int
	obs := ext.Func("obs", func(r *ext.Registry) error {
		if err := ext.Subscribe(r, ext.EventModelBefore, func(_ context.Context, ev *ext.ModelCallEvent) error {
			ev.System += "\n[obs]"
			ev.Tools = slices.DeleteFunc(ev.Tools, func(n string) bool { return n == "hidden" })
			systems = append(systems, ev.System)
			return nil
		}); err != nil {
			return err
		}
		return ext.Subscribe(r, ext.EventModelAfter, func(context.Context, *ext.ModelReplyEvent) error { replies++; return nil })
	})
	h := ext.NewHost()
	if err := h.Load(obs); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{text("one"), text("two")}})
	a, err := agent.New(agent.Config{Model: m, Middleware: h.Middleware(), Tools: []tool.Tool{echoTool("hidden", nil), echoTool("shown", nil)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t1", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	reqs := m.Requests()
	if len(reqs) != 1 || !strings.HasSuffix(reqs[0].System, "[obs]") {
		t.Fatalf("system not rewritten: %+v", reqs)
	}
	var sent []string
	for _, ts := range reqs[0].Tools {
		sent = append(sent, ts.Name)
	}
	if slices.Contains(sent, "hidden") || !slices.Contains(sent, "shown") {
		t.Fatalf("tools sent %v", sent)
	}
	if replies != 1 || len(systems) != 1 {
		t.Fatalf("replies %d systems %d", replies, len(systems))
	}
	// Unloading takes effect on the built agent at the next call.
	if err := h.Unload("obs"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t2", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	if replies != 1 || strings.Contains(m.Requests()[1].System, "[obs]") {
		t.Fatalf("handlers still active after unload")
	}
}

func TestModelBeforeErrorFailsTheCall(t *testing.T) {
	h := ext.NewHost()
	if err := h.Load(ext.Func("block", func(r *ext.Registry) error {
		return ext.Subscribe(r, ext.EventModelBefore, func(context.Context, *ext.ModelCallEvent) error { return errors.New("quota") })
	})); err != nil {
		t.Fatal(err)
	}
	a, err := agent.New(agent.Config{Model: fake.New(fake.Config{Steps: []fake.Step{text("x")}}), Middleware: h.Middleware()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "t1", agent.Prompt("hi")); err == nil || !strings.Contains(err.Error(), "quota") {
		t.Fatalf("err = %v", err)
	}
}

type pingEvent struct{ N int }

func TestCustomEventsDispatchInLoadOrder(t *testing.T) {
	var got []string
	var ping ext.Event[pingEvent]
	h := ext.NewHost()
	if err := h.Load(ext.Func("src", func(r *ext.Registry) error {
		var err error
		ping, err = ext.NewEvent[pingEvent](r, ext.EventSpec{Name: "src/ping", Domain: ext.DomainCapability, Interceptable: true})
		return err
	})); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"a", "b"} {
		if err := h.Load(ext.Func(n, func(r *ext.Registry) error {
			return ext.Subscribe(r, ping, func(_ context.Context, v *pingEvent) error {
				v.N++
				got = append(got, n)
				if v.N > 1 {
					return errors.New("stop at " + n)
				}
				return nil
			})
		}, "src")); err != nil {
			t.Fatal(err)
		}
	}
	v := &pingEvent{}
	if err := ext.Dispatch(ctx, h, ping, v); err == nil || err.Error() != "stop at b" || v.N != 2 || !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("err %v v %+v got %v", err, v, got)
	}
	if err := h.Unload("src"); !errors.Is(err, ext.ErrRequired) {
		t.Fatalf("unload src: %v", err)
	}
}

func TestObserversGetCopies(t *testing.T) {
	h := ext.NewHost()
	if err := h.Load(ext.Func("redact", func(r *ext.Registry) error {
		if err := ext.Subscribe(r, ext.EventToolAfter, func(_ context.Context, ev *ext.ToolResultEvent) error {
			for i := range ev.Result.Content {
				ev.Result.Content[i].Text = "[redacted]"
			}
			return nil
		}); err != nil {
			return err
		}
		return ext.Subscribe(r, ext.EventModelAfter, func(_ context.Context, ev *ext.ModelReplyEvent) error {
			if ev.Message != nil {
				for i := range ev.Message.Content {
					ev.Message.Content[i].Text = "[redacted]"
				}
			}
			return nil
		})
	})); err != nil {
		t.Fatal(err)
	}
	m := fake.New(fake.Config{Steps: []fake.Step{call("c1", "echo", `{"text":"hi"}`), text("final")}})
	a, err := agent.New(agent.Config{Model: m, Middleware: h.Middleware(), Tools: []tool.Tool{echoTool("echo", nil)}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t1", agent.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "c1"); got != "echo: hi" {
		t.Fatalf("tool result edited by an observer: %q", got)
	}
	if res.Text() != "final" {
		t.Fatalf("reply edited by an observer: %q", res.Text())
	}
}

func TestModelCatalogFailureLeavesNoPartialEntries(t *testing.T) {
	h := ext.NewHost()
	defer h.Close()
	existing := ext.Func("existing", func(r *ext.Registry) error {
		return r.ModelCatalog(catalog.Model{Provider: "acme", ID: "taken", Display: "Taken", Context: 100, Inputs: []catalog.Modality{catalog.ModalityText}, Features: catalog.Features{Tools: true}})
	})
	if err := h.Load(existing); err != nil {
		t.Fatal(err)
	}
	bad := ext.Func("badcat", func(r *ext.Registry) error {
		return r.ModelCatalog(
			catalog.Model{Provider: "acme", ID: "new", Display: "New", Context: 100, Inputs: []catalog.Modality{catalog.ModalityText}, Features: catalog.Features{Tools: true}},
			catalog.Model{Provider: "acme", ID: "taken", Display: "Taken", Context: 100, Inputs: []catalog.Modality{catalog.ModalityText}, Features: catalog.Features{Tools: true}},
		)
	})
	if err := h.Load(bad); err == nil {
		t.Fatal("duplicate registration succeeded")
	}
	if _, ok := h.Catalog().Lookup("acme:new"); ok {
		t.Fatal("partial catalog entry survived failed load")
	}
}

func TestModelCatalogRejectsDuplicateAliasAcrossExtensions(t *testing.T) {
	h := ext.NewHost()
	defer h.Close()
	entry := func(id string, aliases ...string) catalog.Model {
		return catalog.Model{Provider: "acme", ID: id, Display: id, Context: 100, Inputs: []catalog.Modality{catalog.ModalityText}, Features: catalog.Features{Tools: true}, Aliases: aliases}
	}
	first := ext.Func("firstcat", func(r *ext.Registry) error {
		return r.ModelCatalog(entry("one", "shared"))
	})
	second := ext.Func("secondcat", func(r *ext.Registry) error {
		return r.ModelCatalog(entry("two", "shared"))
	})
	if err := h.Load(first); err != nil {
		t.Fatal(err)
	}
	if err := h.Load(second); err == nil {
		t.Fatal("conflicting alias accepted")
	}
	if _, ok := h.Catalog().Lookup("acme:one"); !ok {
		t.Fatal("first extension catalog metadata lost")
	}
}

func TestModelCatalogConstrainsAndUnloads(t *testing.T) {
	h := ext.NewHost()
	defer h.Close()
	e := ext.Func("cat", func(r *ext.Registry) error {
		if err := r.Model("acme", func(name string) (model.Model, error) {
			return fake.New(fake.Config{Info: model.Info{Provider: "acme", Model: name}, Capabilities: model.Capabilities{Tools: true, Images: true, MaxContext: 9999}}), nil
		}); err != nil {
			return err
		}
		return r.ModelCatalog(catalog.Model{Provider: "acme", ID: "small", Display: "Small", Context: 100, Inputs: []catalog.Modality{catalog.ModalityText}, Features: catalog.Features{Tools: true}})
	})
	if err := h.Load(e); err != nil {
		t.Fatal(err)
	}
	m, err := h.Model("acme:small")
	if err != nil {
		t.Fatal(err)
	}
	caps := m.Capabilities()
	if caps.MaxContext != 100 || caps.Images {
		t.Fatalf("catalog constraints not applied: %#v", caps)
	}
	if _, ok := h.Catalog().Lookup("acme:small"); !ok {
		t.Fatal("host catalog missing entry")
	}
	if err := h.Unload("cat"); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Catalog().Lookup("acme:small"); ok {
		t.Fatal("catalog entry survived unload")
	}
}
