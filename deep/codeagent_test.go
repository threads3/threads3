package deep_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/local"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/server"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// A deep agent built in Go — a Go tool, its own middleware, a conditional
// approval — runs on the engine by name: the approval parks the run, it
// survives a restart, and the approved call runs.
func TestCodeAgentOnTheEngine(t *testing.T) {
	ws, sd := t.TempDir(), t.TempDir()
	lookup := tool.Func(tool.Spec{Name: "lookup", Version: "1", Effect: tool.EffectExternalWrite, Description: "look up",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			return tool.TextResult("answer 42", false), nil
		})
	mark := agentkit.WrapModelCall("code_mark", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		cp := *r
		cp.System += "\nCODE-MW"
		return next(ctx, &cp)
	})
	helper := deep.EngineAgent{Model: "fake", Version: "1", Options: []deep.Option{deep.WithTools(lookup), deep.WithMiddleware(mark),
		deep.WithInterruptConfig(map[string]agentkit.InterruptConfig{"lookup": {When: func(c *agentkit.ToolCall) bool {
			return strings.Contains(string(c.Input), "secret")
		}}})}}
	open := func(m model.Model, agents map[string]deep.EngineAgent) *local.Client {
		c, err := local.Open(context.Background(), local.Config{Workspace: ws, StateDir: sd, ConfigDir: t.TempDir(),
			Models: map[string]model.Model{"fake": m}, Model: m, DeepAgents: agents,
			NoMCP: true, NoHooks: true, NoInstructions: true, NoSkills: true, NoMemory: true})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	def := deep.EngineDefinition("helper", helper, policy.Config{Mode: policy.ModeFullAuto})
	ctx := runtime.WithScope(context.Background(), "local")

	m1 := fake.New(fake.Config{Steps: []fake.Step{engineCall("c1", "lookup", `{"q":"secret"}`)}})
	c := open(m1, map[string]deep.EngineAgent{"helper": helper})
	ref, err := c.Start(ctx, def, "find it", "")
	if err != nil {
		t.Fatal(err)
	}
	var v runtime.RunView
	waitUntil(t, func() bool { v, _ = c.Get(ctx, ref.RunID); return len(v.Pending) == 1 })
	if !strings.Contains(m1.Requests()[0].System, "CODE-MW") {
		t.Fatalf("own middleware missing: %q", m1.Requests()[0].System)
	}
	c.Close()

	m2 := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{ID: "end", Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: "found 42"}}}}}})
	c = open(m2, map[string]deep.EngineAgent{"helper": helper})
	defer c.Close()
	v, _ = c.Get(ctx, ref.RunID)
	if err := c.Decide(ctx, runtime.Decision{CallID: v.Pending[0].CallID, Approve: true, Actor: "test"}); err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if v, err = c.WaitTerminal(wctx, ref.RunID); err != nil || v.Record.Status != store.RunSucceeded || v.Record.Result != "found 42" {
		t.Fatalf("%v %s %q %+v", err, v.Record.Status, v.Record.Result, v.Record.Error)
	}
	if len(v.Calls) != 1 || !strings.Contains(schema.Text(v.Calls[0].Result.Content), "answer 42") {
		t.Fatalf("calls: %+v", v.Calls)
	}
}

// A definition naming an unregistered code agent fails with the name; a
// code agent spec carrying declarative fields is refused.
func TestCodeAgentErrors(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{text("never")}})
	c, err := local.Open(context.Background(), local.Config{Workspace: t.TempDir(), ConfigDir: t.TempDir(), Model: m,
		NoMCP: true, NoHooks: true, NoInstructions: true, NoSkills: true, NoMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := runtime.WithScope(context.Background(), "local")
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	def := deep.EngineDefinition("ghost", deep.EngineAgent{}, policy.Config{Mode: policy.ModeFullAuto})
	if err := c.CheckDefinition(def); err == nil || !strings.Contains(err.Error(), `"ghost" is not registered`) {
		t.Fatalf("check: %v", err)
	}
	ts := httptest.NewServer(server.New(server.Config{Engine: c.Engine, Token: "tok", Agents: map[string]agent.Definition{"ghost": def}}))
	defer ts.Close()
	req, _ := http.NewRequest("GET", ts.URL+"/v1/agents", nil)
	req.Header.Set("Authorization", "Bearer tok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var list struct{ Agents []server.AgentInfo }
	json.NewDecoder(resp.Body).Decode(&list)
	resp.Body.Close()
	if len(list.Agents) != 1 || !strings.Contains(list.Agents[0].Unavailable, "not registered") {
		t.Fatalf("listing: %+v", list.Agents)
	}
	v, err := c.Run(wctx, def, "hi")
	if err != nil || v.Record.Status != store.RunFailed || v.Record.Error == nil || !strings.Contains(v.Record.Error.Message, `"ghost" is not registered`) {
		t.Fatalf("unregistered: %v %s %+v", err, v.Record.Status, v.Record.Error)
	}
	def.Extensions[deep.ExtDeep] = json.RawMessage(`{"agent":"ghost","skills":["/skills"]}`)
	v, _ = c.Run(wctx, def, "hi")
	if v.Record.Error == nil || !strings.Contains(v.Record.Error.Message, "configure it in its options") {
		t.Fatalf("mixed spec: %+v", v.Record.Error)
	}
}

func waitUntil(t *testing.T, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("timed out")
}

// Respond on the engine: the reviewer's answer is the tool's result and
// the tool never runs — for a code agent's interrupt and for a policy ask.
func TestEngineRespondDecision(t *testing.T) {
	for _, viaPolicy := range []bool{false, true} {
		ran := 0
		ask := tool.Func(tool.Spec{Name: "ask_human", Version: "1", Effect: tool.EffectExternalWrite, Description: "ask",
			InputSchema: json.RawMessage(`{"type":"object"}`)},
			func(context.Context, tool.Call) (tool.Result, error) {
				ran++
				return tool.TextResult("tool ran", false), nil
			})
		opts := []deep.Option{deep.WithTools(ask)}
		pol := policy.Config{Mode: policy.ModeFullAuto}
		if viaPolicy {
			pol = policy.Config{Mode: policy.ModeSuggest}
		} else {
			opts = append(opts, deep.WithInterruptConfig(map[string]agentkit.InterruptConfig{"ask_human": {Allowed: []agentkit.DecisionType{agentkit.Respond}}}))
		}
		a := deep.EngineAgent{Model: "fake", Options: opts}
		m := fake.New(fake.Config{Steps: []fake.Step{engineCall("q", "ask_human", `{}`), text("thanks")}})
		c, err := local.Open(context.Background(), local.Config{Workspace: t.TempDir(), ConfigDir: t.TempDir(), Model: m,
			Models: map[string]model.Model{"fake": m}, DeepAgents: map[string]deep.EngineAgent{"asker": a},
			NoMCP: true, NoHooks: true, NoInstructions: true, NoSkills: true, NoMemory: true})
		if err != nil {
			t.Fatal(err)
		}
		ctx := runtime.WithScope(context.Background(), "local")
		ref, _ := c.Start(ctx, deep.EngineDefinition("asker", a, pol), "go", "")
		var v runtime.RunView
		waitUntil(t, func() bool { v, _ = c.Get(ctx, ref.RunID); return len(v.Pending) == 1 })
		if err := c.Decide(ctx, runtime.Decision{CallID: v.Pending[0].CallID, Respond: true, Approve: true, Message: "x"}); err == nil {
			t.Fatal("respond with approve accepted")
		}
		if err := c.Decide(ctx, runtime.Decision{CallID: v.Pending[0].CallID, Respond: true, Message: "blue", Actor: "test"}); err != nil {
			t.Fatal(err)
		}
		wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		v, err = c.WaitTerminal(wctx, ref.RunID)
		cancel()
		c.Close()
		if err != nil || v.Record.Status != store.RunSucceeded || ran != 0 || len(v.Calls) != 1 || v.Calls[0].Result.IsError ||
			schema.Text(v.Calls[0].Result.Content) != "blue" {
			t.Fatalf("policy=%v: %v %s ran=%d calls=%+v", viaPolicy, err, v.Record.Status, ran, v.Calls)
		}
	}
}
