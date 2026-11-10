package prebuilt_test

import (
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func TestPolicyModesRulesAndApproval(t *testing.T) {
	var reads, writes atomic.Int32
	read := counted("look", tool.EffectReadOnly, &reads, func(int32) (tool.Result, error) { return tool.TextResult("seen", false), nil })
	write := counted("save", tool.EffectWorkspaceWrite, &writes, func(int32) (tool.Result, error) { return tool.TextResult("saved", false), nil })
	rm := counted("rm", tool.EffectExec, &writes, func(int32) (tool.Result, error) { return tool.TextResult("removed", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{
		calls([3]string{"a", "look", `{}`}, [3]string{"b", "save", `{}`}, [3]string{"c", "rm", `{}`}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(read, write, rm), agentkit.WithMiddleware(prebuilt.Policy(prebuilt.PolicyConfig{
		Policy: policy.Config{Mode: policy.ModeSuggest, Rules: []policy.Rule{{Tool: "rm", Decision: policy.DecisionDeny}}}})))
	res, err := a.Invoke(ctx, "t", agentkit.Prompt("go"))
	if err != nil || len(res.Interrupts) != 1 || reads.Load() != 1 || writes.Load() != 0 {
		t.Fatalf("%v interrupts=%d reads=%d writes=%d", err, len(res.Interrupts), reads.Load(), writes.Load())
	}
	for _, req := range agentkit.Requests(res) {
		if req.Tool != "save" {
			t.Fatalf("asked about %s", req.Tool)
		}
	}
	res, err = a.Invoke(ctx, "t", agentkit.ApproveAll(res))
	if err != nil || res.Text() != "done" || writes.Load() != 1 {
		t.Fatalf("%v %q writes=%d", err, res.Text(), writes.Load())
	}
	if rs := results(res); !strings.Contains(schema.Text(rs[2].Content), "denied by policy") {
		t.Fatalf("rm: %+v", rs[2])
	}
}

func TestPolicyPlanModeAndReject(t *testing.T) {
	var n atomic.Int32
	write := counted("save", tool.EffectWorkspaceWrite, &n, func(int32) (tool.Result, error) { return tool.TextResult("saved", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"a", "save", `{}`}), text("ok")}})
	a, _ := agentkit.New(m, agentkit.WithTools(write), agentkit.WithMiddleware(prebuilt.Policy(prebuilt.PolicyConfig{Policy: policy.Config{Mode: policy.ModePlan}})))
	res, _ := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if n.Load() != 0 || !strings.Contains(schema.Text(results(res)[0].Content), "plan mode") {
		t.Fatalf("plan: %+v", results(res))
	}
	m2 := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"a", "save", `{}`}), text("ok")}})
	b, _ := agentkit.New(m2, agentkit.WithTools(write), agentkit.WithMiddleware(prebuilt.Policy(prebuilt.PolicyConfig{Policy: policy.Config{Mode: policy.ModeSuggest}})))
	res, _ = b.Invoke(ctx, "t", agentkit.Prompt("go"))
	res, _ = b.Invoke(ctx, "t", agentkit.Decide(res, func(agentkit.ApprovalRequest) agentkit.Decision {
		return agentkit.Decision{Type: agentkit.Reject, Message: "not now"}
	}))
	if n.Load() != 0 || !strings.Contains(schema.Text(results(res)[0].Content), "not now") {
		t.Fatalf("reject: %+v", results(res))
	}
}

func TestPolicyContract(t *testing.T) {
	mwtest.Check(t, prebuilt.Policy(prebuilt.PolicyConfig{Policy: policy.Config{Mode: policy.ModeFullAuto}}))
}

func TestHooksDenyAndRedact(t *testing.T) {
	p, err := hooks.ParsePolicy([]byte(`{"rules":[
		{"event":"pre","tools":["rm"],"action":"deny","message":"no deleting"},
		{"event":"post","tools":["look"],"action":"redact","pattern":"secret-\\d+"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	runner, err := hooks.NewPolicyRunner(p, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	var n atomic.Int32
	look := counted("look", tool.EffectReadOnly, &n, func(int32) (tool.Result, error) { return tool.TextResult("key secret-42", false), nil })
	rm := counted("rm", tool.EffectExec, &n, func(int32) (tool.Result, error) { return tool.TextResult("gone", false), nil })
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"a", "look", `{}`}, [3]string{"b", "rm", `{}`}), text("done")}})
	a, _ := agentkit.New(m, agentkit.WithTools(look, rm), agentkit.WithMiddleware(prebuilt.Hooks(runner, "")))
	res, err := a.Invoke(ctx, "", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	rs := results(res)
	if strings.Contains(schema.Text(rs[0].Content), "secret-42") || !strings.Contains(schema.Text(rs[1].Content), "no deleting") || n.Load() != 1 {
		t.Fatalf("results %+v ran=%d", rs, n.Load())
	}
}
