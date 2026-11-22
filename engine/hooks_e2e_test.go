package engine_test

// Tool-hook (PreToolUse/PostToolUse) integration: hooks are the user's
// own `bash -c` commands, run outside the sandbox and outside the
// engine's DB transactions; they can only TIGHTEN policy, never loosen.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/engine"
	"github.com/threads3/threads3/hooks"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/store"
	"github.com/threads3/threads3/tool"
)

func hookRunner(t *testing.T, cfg string) *hooks.Runner {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "hooks.json"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := hooks.Load(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	return hooks.NewRunner(res)
}

func echoTool() tool.Tool {
	return funcTool("echo", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		var in map[string]any
		_ = json.Unmarshal(c.Input, &in)
		return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "echo:" + fmt.Sprint(in["text"])}}}, nil
	})
}

func hookEngine(t *testing.T, r *hooks.Runner, steps ...fake.Step) *engine.Engine {
	t.Helper()
	st := testStore(t)
	reg := regWith(t, echoTool())
	cfg := engine.Config{Store: st, Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: steps})},
		DefaultModel: "fake", Tools: reg, Workdir: t.TempDir(), Retry: fastRetry(), Hooks: r}
	e, err := engine.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// hookEvents drains the event stream until the watch goes quiet (a
// parked run never closes its channel — hence the short deadline).
func hookEvents(t *testing.T, e *engine.Engine, runID string) []schema.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ch, err := e.Watch(ctx, runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []schema.Event
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				return out
			}
			out = append(out, ev)
		case <-ctx.Done():
			return out
		}
	}
}

func runEcho(t *testing.T, e *engine.Engine) engine.RunView {
	t.Helper()
	ref, err := e.Submit(context.Background(), engine.SubmitRequest{
		Definition: autoDef("echo"), Input: engine.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func hookCallStep(name, callID string) fake.Step {
	return fake.Step{Message: toolMsg(callID, name, json.RawMessage(`{"text":"x"}`))}
}

func TestHookPreDeny(t *testing.T) {
	r := hookRunner(t, `{"hooks":{"PreToolUse":[{"matcher":"echo","command":"exit 2","timeout":5}]}}`)
	e := hookEngine(t, r, hookCallStep("echo", "c1"), fake.Step{Message: textMsg("done")})
	v := runEcho(t, e)
	evs := hookEvents(t, e, v.Record.ID)
	var denied, ran bool
	for _, ev := range evs {
		if ev.Type == schema.EventHookRan {
			ran = true
		}
	}
	if len(v.Calls) == 0 || v.Calls[0].Status != store.CallDenied ||
		!strings.Contains(callText(v, 0), "tool call blocked by hook") {
		denied = false
	} else {
		denied = true
	}
	if !denied || !ran {
		t.Fatalf("denied=%v ran=%v calls=%+v", denied, ran, v.Calls)
	}
}

func TestHookPreAskForcesApproval(t *testing.T) {
	r := hookRunner(t, `{"hooks":{"PreToolUse":[{"matcher":"echo","command":"echo '{\"decision\":\"ask\",\"reason\":\"confirm me\"}'","timeout":5}]}}`)
	e := hookEngine(t, r, hookCallStep("echo", "c1"), fake.Step{Message: textMsg("done")})
	ref, err := e.Submit(context.Background(), engine.SubmitRequest{
		Definition: autoDef("echo"), Input: engine.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "hook ask approval", func() bool {
		v, _ := e.Get(context.Background(), ref.RunID)
		return len(v.Pending) == 1
	})
	var reason string
	for _, ev := range hookEvents(t, e, ref.RunID) {
		if ev.Type == schema.EventApprovalRequested {
			var d map[string]any
			_ = json.Unmarshal(ev.Data, &d)
			reason, _ = d["reason"].(string)
		}
	}
	if !strings.Contains(reason, "hook:") {
		t.Fatalf("approval reason: %q", reason)
	}
}

func TestHookPostAppend(t *testing.T) {
	r := hookRunner(t, `{"hooks":{"PostToolUse":[{"matcher":"echo","command":"echo HINT","timeout":5}]}}`)
	e := hookEngine(t, r, hookCallStep("echo", "c1"), fake.Step{Message: textMsg("done")})
	v := runEcho(t, e)
	if len(v.Calls) == 0 || !strings.Contains(callText(v, 0), "[hook] HINT") {
		t.Fatalf("post hook output not appended: %+v", v.Calls)
	}
}

func TestHookGlobAndFailOpen(t *testing.T) {
	// nonexistent tool_name glob never matches; spawn failure → hook.error + proceed
	r := hookRunner(t, `{"hooks":{"PreToolUse":[{"matcher":"other_*","command":"exit 2","timeout":5},{"matcher":"echo","command":"nonexistent-cmd-xyz 2>/dev/null; echo still-fine","timeout":5}]}}`)
	e := hookEngine(t, r, hookCallStep("echo", "c1"), fake.Step{Message: textMsg("done")})
	v := runEcho(t, e)
	if len(v.Calls) == 0 || v.Calls[0].Status != store.CallSucceeded {
		t.Fatalf("call should succeed (glob miss + hook exit-0): %+v", v.Calls)
	}
}

// A hook deny must also beat a policy "ask": otherwise an approval could
// run a call the user's hook blocked.
func TestHookDenyBeatsPolicyAsk(t *testing.T) {
	r := hookRunner(t, `{"hooks":{"PreToolUse":[{"matcher":"echo","command":"echo no >&2; exit 2","timeout":5}]}}`)
	e := hookEngine(t, r, hookCallStep("echo", "c1"), fake.Step{Message: textMsg("done")})
	def := autoDef("echo")
	def.Policy.Rules = []policy.Rule{{Tool: "echo", Decision: policy.DecisionAsk}}
	ref, err := e.Submit(context.Background(), engine.SubmitRequest{Definition: def, Input: engine.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := e.WaitTerminal(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Calls) == 0 || v.Calls[0].Status != store.CallDenied || len(v.Pending) != 0 ||
		!strings.Contains(callText(v, 0), "tool call blocked by hook: no") {
		t.Fatalf("hook deny under policy ask: calls=%+v pending=%d", v.Calls, len(v.Pending))
	}
}

func TestLifecycleHooks(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "ran")
	cfg := `{"hooks": {
		"UserPromptSubmit": [{"command": "grep -q blocked && exit 2 || exit 0"}],
		"SessionStart": [{"command": "echo start >> ` + marker + `"}],
		"Stop": [{"command": "echo stop >> ` + marker + `"}]
	}}`
	e := hookEngine(t, hookRunner(t, cfg), fake.Step{Message: textMsg("done")})

	// a denied prompt never reaches the engine
	if _, err := e.Submit(context.Background(), engine.SubmitRequest{
		Definition: agent.Definition{Name: "t", Model: "fake"}, Input: engine.TextInput("blocked input")}); err == nil {
		t.Fatal("denied prompt submitted")
	}
	// an allowed prompt runs start + finish hooks
	ref, err := e.Submit(context.Background(), engine.SubmitRequest{
		Definition: agent.Definition{Name: "t", Model: "fake"}, Input: engine.TextInput("hello")})
	if err != nil {
		t.Fatal(err)
	}
	hookEvents(t, e, ref.RunID)
	deadline := time.Now().Add(5 * time.Second)
	var data []byte
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(marker)
		if strings.Contains(string(data), "start") && strings.Contains(string(data), "stop") {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !strings.Contains(string(data), "start") {
		t.Error("SessionStart hook did not run")
	}
	if !strings.Contains(string(data), "stop") {
		t.Error("Stop hook did not run")
	}
}
