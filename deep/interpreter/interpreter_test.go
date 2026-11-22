package interpreter_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/deep/interpreter"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

var ctx = context.Background()

func text(s string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
}

func call(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func toolText(r *agentkit.Result, callID string) string {
	for _, m := range r.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && b.ToolCallID == callID {
				return agentkit.TextOf(schema.Message{Content: b.Content})
			}
		}
	}
	return ""
}

func TestInterpreterBridgesToolsAndKeepsState(t *testing.T) {
	var lookups atomic.Int32
	lookup := tool.Typed(tool.Spec{Name: "city_temp", Version: "1", Effect: tool.EffectReadOnly, Description: "temperature"},
		func(_ context.Context, _ tool.Call, in struct {
			City string `json:"city"`
		}) (tool.Result, error) {
			lookups.Add(1)
			return tool.TextResult(map[string]string{"oslo": "3", "rome": "18"}[in.City], false), nil
		})
	var sent atomic.Int32
	send := tool.Func(tool.Spec{Name: "send_mail", Version: "1", Effect: tool.EffectExternalWrite, Description: "send"},
		func(context.Context, tool.Call) (tool.Result, error) {
			sent.Add(1)
			return tool.TextResult("sent", false), nil
		})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("e1", "eval", `{"code":"const t = await Promise.all(['oslo','rome'].map(c => tools.cityTemp({city: c}))); state.seen = t; console.log('fetched'); return t.map(Number).reduce((a,b)=>a+b)"}`),
		call("e2", "eval", `{"code":"return state.seen.length"}`),
		call("e3", "eval", `{"code":"const t = await tools.cityTemp({city: 'oslo'}); const r = await tools.sendMail({}); return t + ' ' + r"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithTools(lookup, send),
		deep.WithInterruptOn("send_mail"), deep.WithInterpreter(interpreter.New(interpreter.Config{Tools: []string{"*", "send_mail"}})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	// e3's send_mail is under approval: the evaluation pauses
	if len(res.Interrupts) != 1 || sent.Load() != 0 || lookups.Load() != 3 {
		t.Fatalf("approval pause: interrupts=%d sent=%d lookups=%d", len(res.Interrupts), sent.Load(), lookups.Load())
	}
	if res, err = a.Invoke(ctx, "t", agentkit.ApproveAll(res)); err != nil {
		t.Fatal(err)
	}
	if got := toolText(res, "e1"); !strings.Contains(got, "fetched") || !strings.Contains(got, "result:\n21") {
		t.Fatalf("e1 = %q lookups=%d", got, lookups.Load())
	}
	if got := toolText(res, "e2"); !strings.HasSuffix(got, "result:\n2") {
		t.Fatalf("state across evals: %q", got)
	}
	// approved: the script ran again, the finished lookup answered from the
	// journal (not executed twice), the mail went out once
	if got := toolText(res, "e3"); !strings.HasSuffix(got, `"3 sent"`) || lookups.Load() != 3 || sent.Load() != 1 {
		t.Fatalf("e3 = %q lookups=%d sent=%d", got, lookups.Load(), sent.Load())
	}
}

func TestInterpreterDynamicSubAgents(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{text("report A"), text("report B")}})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("e", "eval", `{"code":"const r = []; for (const x of ['A','B']) r.push(await task({description: 'study ' + x, subagent_type: 'analyst'})); return r"}`),
		text("done"),
	}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithSubAgents(deep.SubAgent{Name: "analyst", Description: "analyses", Model: child}),
		deep.WithInterpreter(interpreter.New(interpreter.Config{})))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || !strings.Contains(toolText(res, "e"), `["report A","report B"]`) {
		t.Fatalf("%v %q", err, toolText(res, "e"))
	}
}

func TestInterpreterLimits(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{call("e", "eval", `{"code":"while(true){}"}`), text("done")}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithInterpreter(interpreter.New(interpreter.Config{Timeout: 300_000_000})))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || !strings.Contains(toolText(res, "e"), "stopped") {
		t.Fatalf("%v %q", err, toolText(res, "e"))
	}
}

// Two calls under approval in one evaluation: the first approved, the
// second rejected. The re-run answers the first from the journal, so its
// pause is skipped; the rejection must still reach the second call (an
// answer matched by order would approve it).
func TestInterpreterNestedApprovalsReachTheirCalls(t *testing.T) {
	var mu sync.Mutex
	sent := map[string]int{}
	send := tool.Func(tool.Spec{Name: "send_mail", Version: "1", Effect: tool.EffectExternalWrite, Description: "send",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"to":{"type":"string"}},"required":["to"]}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			var in struct{ To string }
			_ = json.Unmarshal(c.Input, &in)
			mu.Lock()
			sent[in.To]++
			mu.Unlock()
			return tool.TextResult("sent "+in.To, false), nil
		})
	m := fake.New(fake.Config{Steps: []fake.Step{
		call("e", "eval", `{"code":"const a = await tools.sendMail({to:'one'}); let b; try { b = await tools.sendMail({to:'two'}); } catch (e) { b = 'refused: ' + e.message; } return [a, b]"}`),
		text("done"),
	}})
	a, err := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(), deep.WithTools(send),
		deep.WithInterruptOn("send_mail"), deep.WithInterpreter(interpreter.New(interpreter.Config{Tools: []string{"send_mail"}})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || len(res.Interrupts) != 1 {
		t.Fatalf("first pause: %v %d", err, len(res.Interrupts))
	}
	if res, err = a.Invoke(ctx, "t", agentkit.ApproveAll(res)); err != nil || len(res.Interrupts) != 1 {
		t.Fatalf("second pause: %v %d sent=%v", err, len(res.Interrupts), sent)
	}
	res, err = a.Invoke(ctx, "t", agentkit.Decide(res, func(agentkit.ApprovalRequest) agentkit.Decision {
		return agentkit.Decision{Type: agentkit.Reject, Message: "no"}
	}))
	if err != nil {
		t.Fatal(err)
	}
	got := toolText(res, "e")
	mu.Lock()
	defer mu.Unlock()
	if sent["one"] != 1 || sent["two"] != 0 || !strings.Contains(got, `"sent one"`) || !strings.Contains(got, "refused") {
		t.Fatalf("sent=%v result=%q", sent, got)
	}
}

// slowModel counts how many calls are in flight at once.
type slowModel struct {
	*fake.Model
	cur, peak atomic.Int32
}

func (m *slowModel) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	n := m.cur.Add(1)
	for {
		p := m.peak.Load()
		if n <= p || m.peak.CompareAndSwap(p, n) {
			break
		}
	}
	time.Sleep(150 * time.Millisecond)
	defer m.cur.Add(-1)
	return m.Model.Stream(ctx, req)
}

// task() calls started together run concurrently; responseSchema answers
// arrive as objects; Deep Agents' camelCase argument names work.
func TestInterpreterParallelTasksWithSchema(t *testing.T) {
	child := &slowModel{Model: fake.New(fake.Config{Steps: []fake.Step{text(`{"n":1}`), text(`{"n":1}`), text(`{"n":1}`)}})}
	code := `const rs = await Promise.all(['A','B','C'].map((x) => task({description: 'count ' + x, subagentType: 'analyst', responseSchema: {type: 'object', properties: {n: {type: 'integer'}}, required: ['n']}}))); return rs.reduce((s, r) => s + r.n, 0)`
	raw, _ := json.Marshal(map[string]string{"code": code})
	m := fake.New(fake.Config{Steps: []fake.Step{call("e", "eval", string(raw)), text("done")}})
	a, _ := deep.New(m, deep.InMemory(), deep.WithoutGeneralPurpose(),
		deep.WithSubAgents(deep.SubAgent{Name: "analyst", Description: "analyses", Model: child}),
		deep.WithInterpreter(interpreter.New(interpreter.Config{})))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || !strings.HasSuffix(toolText(res, "e"), "3") {
		t.Fatalf("%v %q", err, toolText(res, "e"))
	}
	if child.peak.Load() < 2 {
		t.Fatalf("sub-agents ran one at a time (peak %d)", child.peak.Load())
	}
}
