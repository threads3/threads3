package team_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/team"
	"github.com/threads3/threads3/tool"
)

func textStep(text string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}
}

func callStep(id, name, input string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: id, ToolName: name, Input: json.RawMessage(input)}}}}
}

func quote(s string) string { raw, _ := json.Marshal(s); return string(raw) }

func outputCall(id, city string) fake.Step {
	return callStep(id, agent.OutputName, `{"city":`+quote(city)+`}`)
}

func TestAgentToolRunsChildThread(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	child, err := agent.New(agent.Config{Model: fake.New(fake.Config{Steps: []fake.Step{textStep("child answer")}}), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := agent.New(agent.Config{
		Model: fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "ask_child", `{"input":"do child work"}`), textStep("parent done")}}),
		Store: store,
		Tools: []tool.Tool{team.AgentTool("ask_child", "", child)},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := parent.Invoke(ctx, "", agent.Prompt("delegate"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("status %+v pending %+v", res.Status, res.Pending)
	}
	entries, err := parent.Entries(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range entries {
		if log.Message.Is(e) && strings.Contains(string(e.Data), "child answer") {
			found = true
		}
	}
	if !found {
		t.Fatalf("child answer not in parent tool result")
	}
}

func TestTransferRouterSwitchesTargetAndRewritesHistory(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	first, err := agent.New(agent.Config{
		Model: fake.New(fake.Config{Steps: []fake.Step{textStep("first answer"), callStep("h1", "transfer_to_target", `{"reason":"specialist"}`)}}),
		Store: store,
		Tools: []tool.Tool{team.Transfer("target", team.LastNHistory(0))},
	})
	if err != nil {
		t.Fatal(err)
	}
	targetModel := fake.New(fake.Config{Steps: []fake.Step{textStep("target answer")}})
	targetTool := tool.Func(tool.Spec{Name: "target_only", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil })
	target, err := agent.New(agent.Config{Model: targetModel, Store: store, Tools: []tool.Tool{targetTool}})
	if err != nil {
		t.Fatal(err)
	}
	r, err := team.NewRouter("first", map[string]*agent.Agent{"first": first, "target": target})
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.Run(ctx, "start")
	if err != nil {
		t.Fatal(err)
	}
	res, err = r.Invoke(ctx, res.Thread, agent.Prompt("need target"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.Target(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if got != "target" {
		t.Fatalf("target %q", got)
	}
	res, err = r.Invoke(ctx, res.Thread, agent.Prompt("continue"))
	if err != nil {
		t.Fatalf("err %v target requests %d", err, len(targetModel.Requests()))
	}
	if res.Message == nil || !strings.Contains(res.Message.Content[0].Text, "target answer") {
		t.Fatalf("result %+v", res)
	}
	if len(targetModel.Requests()) != 1 {
		t.Fatalf("target requests %d", len(targetModel.Requests()))
	}
	if len(targetModel.Requests()[0].Tools) != 1 || targetModel.Requests()[0].Tools[0].Name != "target_only" {
		t.Fatalf("target tools %+v", targetModel.Requests()[0].Tools)
	}
	seenCalls := map[string]bool{}
	for _, m := range targetModel.Requests()[0].Messages {
		for _, b := range m.Content {
			if b.Text == "start" || b.Text == "first answer" {
				t.Fatalf("pre-transfer completed round remained visible")
			}
			if b.Type == schema.BlockToolUse {
				seenCalls[b.ToolCallID] = true
			}
			if b.Type == schema.BlockToolResult && !seenCalls[b.ToolCallID] {
				t.Fatalf("orphaned tool result %s in %+v", b.ToolCallID, targetModel.Requests()[0].Messages)
			}
		}
	}
}

type answer struct {
	City string `json:"city"`
}

func TestTaskRetriesFailedGuardrail(t *testing.T) {
	ctx := context.Background()
	agentStore := log.NewMemory()
	outputSchema := json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`)
	tm := fake.New(fake.Config{Steps: []fake.Step{outputCall("o1", "bad"), outputCall("o2", "Oslo")}})
	ta, err := agent.New(agent.Config{Model: tm, Store: agentStore, Output: &agent.OutputSpec{Schema: outputSchema}})
	if err != nil {
		t.Fatal(err)
	}
	task := team.Task[answer]{Description: "answer city", Agent: ta, Guardrails: []team.Guardrail[answer]{func(_ context.Context, out answer) error {
		if out.City == "bad" {
			return errors.New("bad city")
		}
		return nil
	}}}
	wfStore := log.NewMemory()
	run, err := durable.Run(ctx, wfStore, "task-workflow", func(c durable.Ctx) (answer, error) {
		return team.Run(c, task, "weather")
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Out.City != "Oslo" {
		t.Fatalf("out %+v", run.Out)
	}
	if len(tm.Requests()) != 2 {
		t.Fatalf("model requests %d", len(tm.Requests()))
	}
	if !strings.Contains(lastUserText(tm.Requests()[1]), "bad city") {
		t.Fatalf("retry prompt %q", lastUserText(tm.Requests()[1]))
	}
}

func lastUserText(req *model.Request) string {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role != schema.RoleUser {
			continue
		}
		var out strings.Builder
		for _, b := range req.Messages[i].Content {
			if b.Type == schema.BlockText {
				out.WriteString(b.Text)
			}
		}
		return out.String()
	}
	return ""
}

func TestSequentialAndParallelWorkflows(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	mk := func(text string) *agent.Agent {
		a, err := agent.New(agent.Config{Model: fake.New(fake.Config{Steps: []fake.Step{textStep(text)}}), Store: store})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	wfStore := log.NewMemory()
	run, err := durable.Run(ctx, wfStore, "seq-workflow", func(c durable.Ctx) (team.Result, error) {
		return team.Sequential("seq", mk("first"), mk("second"))(c, "start")
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Out.Output != "second" {
		t.Fatalf("sequential %+v", run.Out)
	}

	run, err = durable.Run(ctx, wfStore, "parallel-workflow", func(c durable.Ctx) (team.Result, error) {
		return team.Parallel("par", func(results []team.Result) (team.Result, error) {
			return team.Result{Output: results[0].Output + "+" + results[1].Output}, nil
		}, mk("left"), mk("right"))(c, "start")
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Out.Output != "left+right" {
		t.Fatalf("parallel %+v", run.Out)
	}
}

func TestLoopAndPlanExecute(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	mk := func(text string) *agent.Agent {
		a, err := agent.New(agent.Config{Model: fake.New(fake.Config{Steps: []fake.Step{textStep(text)}}), Store: store})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	wfStore := log.NewMemory()
	run, err := durable.Run(ctx, wfStore, "loop-workflow", func(c durable.Ctx) (team.Result, error) {
		body := team.Sequential("body", mk("done"))
		return team.Loop("loop", body, func(r team.Result) bool { return r.Output == "done" }, 3)(c, "start")
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Out.Output != "done" {
		t.Fatalf("loop %+v", run.Out)
	}

	run, err = durable.Run(ctx, wfStore, "plan-workflow", func(c durable.Ctx) (team.Result, error) {
		return team.PlanExecute("pe", mk("plan"), mk("executed"), nil, 2)(c, "goal")
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Out.Output != "executed" {
		t.Fatalf("plan execute %+v", run.Out)
	}
}

func TestSupervisorNestedApprovalPropagatesAndRecovers(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	lookup := tool.Func(tool.Spec{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("approved data", false), nil
	})
	workerModel := fake.New(fake.Config{Steps: []fake.Step{callStep("w1", "lookup", `{}`), textStep("worker done")}})
	worker, err := agent.New(agent.Config{Model: workerModel, Store: store, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")}})
	if err != nil {
		t.Fatal(err)
	}
	tools, err := team.WorkerTools(map[string]*agent.Agent{"worker": worker})
	if err != nil {
		t.Fatal(err)
	}
	supervisorModel := fake.New(fake.Config{Steps: []fake.Step{callStep("s1", "ask_worker", `{"input":"work"}`), textStep("supervisor done")}})
	supervisor, err := agent.New(agent.Config{Model: supervisorModel, Store: store, Tools: tools})
	if err != nil {
		t.Fatal(err)
	}
	wfStore := log.NewMemory()
	workflow := func(c durable.Ctx) (team.Result, error) {
		return team.Supervisor("sup", supervisor, map[string]*agent.Agent{"worker": worker})(c, "delegate")
	}
	run, err := durable.Run(ctx, wfStore, "supervisor-workflow", workflow)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != durable.StatusPaused || len(run.Pending) != 1 {
		t.Fatalf("run %+v", run)
	}
	var wfPrompt team.PendingAgent
	if err := json.Unmarshal(run.Pending[0].Prompt, &wfPrompt); err != nil {
		t.Fatal(err)
	}
	if wfPrompt.Thread == "" || len(wfPrompt.Pending) != 1 {
		t.Fatalf("workflow prompt %+v", wfPrompt)
	}

	// The supervisor's tool wait carries the worker thread and approval key.
	entries, err := supervisor.Entries(ctx, wfPrompt.Thread)
	if err != nil {
		t.Fatal(err)
	}
	var nested team.PendingAgent
	found := false
	for _, e := range entries {
		if !log.Await.Is(e) {
			continue
		}
		aw, err := log.Await.Decode(e)
		if err != nil || aw.Key != wfPrompt.Pending[0] {
			continue
		}
		if err := json.Unmarshal(aw.Prompt, &nested); err != nil {
			t.Fatal(err)
		}
		found = true
	}
	if !found || nested.Thread == "" || len(nested.Pending) != 1 {
		t.Fatalf("nested prompt %+v found=%v", nested, found)
	}
	if _, err := worker.Resume(ctx, nested.Thread, map[string]any{nested.Pending[0]: true}); err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, store, wfPrompt.Thread, map[string]any{wfPrompt.Pending[0]: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := supervisor.Continue(ctx, wfPrompt.Thread); err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, wfStore, "supervisor-workflow", map[string]any{run.Pending[0].Key: true}); err != nil {
		t.Fatal(err)
	}
	run, err = durable.Run(ctx, wfStore, "supervisor-workflow", workflow)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != durable.StatusDone || run.Out.Output != "supervisor done" {
		t.Fatalf("run %+v", run)
	}
	if len(workerModel.Requests()) != 2 || len(supervisorModel.Requests()) != 2 {
		t.Fatalf("requests worker=%d supervisor=%d", len(workerModel.Requests()), len(supervisorModel.Requests()))
	}
}

func TestBuiltinGuardrails(t *testing.T) {
	type out struct {
		City string `json:"city"`
	}
	ctx := context.Background()
	if err := team.JSONSchema[out](json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`))(ctx, out{City: "Oslo"}); err != nil {
		t.Fatal(err)
	}
	if err := team.MaxLength[out](20)(ctx, out{City: "Oslo"}); err != nil {
		t.Fatal(err)
	}
	judge := fake.New(fake.Config{Steps: []fake.Step{textStep("PASS")}})
	if err := team.LLMJudge[out](judge, "city must be Oslo")(ctx, out{City: "Oslo"}); err != nil {
		t.Fatal(err)
	}
}

func TestAgentToolSurfacesNestedApprovalForRecovery(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	lookup := tool.Func(tool.Spec{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("approved data", false), nil
	})
	childModel := fake.New(fake.Config{Steps: []fake.Step{callStep("w1", "lookup", `{}`), textStep("worker done")}})
	child, err := agent.New(agent.Config{Model: childModel, Store: store, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")}})
	if err != nil {
		t.Fatal(err)
	}
	delegate := team.AgentTool("ask_worker", "", child)
	res, err := delegate.Execute(ctx, tool.Call{TaskID: "parent", CallID: "delegate-1", Input: json.RawMessage(`{"input":"work"}`)})
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Thread  string   `json:"thread"`
		Pending []string `json:"pending"`
	}
	if err := json.Unmarshal([]byte(res.Content[0].Text), &out); err != nil {
		t.Fatal(err)
	}
	if out.Thread == "" || len(out.Pending) != 1 {
		t.Fatalf("out %+v text %q", out, res.Content[0].Text)
	}
	if _, err := child.Resume(ctx, out.Thread, map[string]any{out.Pending[0]: true}); err != nil {
		t.Fatal(err)
	}
	if len(childModel.Requests()) != 2 {
		t.Fatalf("worker model requests %d", len(childModel.Requests()))
	}
}

func TestWorkflowPausesForDelegatedApprovalAndContinues(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	lookup := tool.Func(tool.Spec{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("approved data", false), nil
	})
	workerModel := fake.New(fake.Config{Steps: []fake.Step{callStep("w1", "lookup", `{}`), textStep("approved answer")}})
	worker, err := agent.New(agent.Config{Model: workerModel, Store: store, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")}})
	if err != nil {
		t.Fatal(err)
	}
	wfStore := log.NewMemory()
	workflow := func(c durable.Ctx) (team.Result, error) {
		return team.Sequential("seq", worker)(c, "start")
	}
	run, err := durable.Run(ctx, wfStore, "approval-workflow", workflow)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != durable.StatusPaused || len(run.Pending) != 1 {
		t.Fatalf("run %+v", run)
	}
	var prompt team.PendingAgent
	if err := json.Unmarshal(run.Pending[0].Prompt, &prompt); err != nil {
		t.Fatal(err)
	}
	if prompt.Thread == "" || len(prompt.Pending) != 1 {
		t.Fatalf("prompt %+v", prompt)
	}
	if _, err := worker.Resume(ctx, prompt.Thread, map[string]any{prompt.Pending[0]: true}); err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, wfStore, "approval-workflow", map[string]any{run.Pending[0].Key: true}); err != nil {
		t.Fatal(err)
	}
	run, err = durable.Run(ctx, wfStore, "approval-workflow", workflow)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != durable.StatusDone || run.Out.Output != "approved answer" {
		t.Fatalf("run %+v", run)
	}
	if len(workerModel.Requests()) != 2 {
		t.Fatalf("worker requests %d", len(workerModel.Requests()))
	}
}

func TestSeparateWorkflowThreadsGetSeparateDelegations(t *testing.T) {
	ctx := context.Background()
	agentStore := log.NewMemory()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("one"), textStep("two")}})
	worker, err := agent.New(agent.Config{Model: fm, Store: agentStore})
	if err != nil {
		t.Fatal(err)
	}
	wfStore := log.NewMemory()
	workflow := func(c durable.Ctx) (team.Result, error) {
		return team.Sequential("seq", worker)(c, "same input")
	}
	first, err := durable.Run(ctx, wfStore, "wf-one", workflow)
	if err != nil {
		t.Fatal(err)
	}
	second, err := durable.Run(ctx, wfStore, "wf-two", workflow)
	if err != nil {
		t.Fatal(err)
	}
	if first.Out.Thread == second.Out.Thread {
		t.Fatalf("shared child thread %s", first.Out.Thread)
	}
	if len(fm.Requests()) != 2 {
		t.Fatalf("requests %d", len(fm.Requests()))
	}
}

func TestLastNHistoryKeepsCompletedRoundBeforeTransfer(t *testing.T) {
	message := func(role schema.Role, text string) log.Entry {
		e, err := log.Message.New(schema.Message{Role: role, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	entries := []log.Entry{
		message(schema.RoleUser, "u1"), message(schema.RoleAssistant, "a1"),
		message(schema.RoleUser, "u2"), message(schema.RoleAssistant, "a2"),
		message(schema.RoleUser, "u3"), message(schema.RoleAssistant, "transfer"),
	}
	for i := range entries {
		entries[i].ID = string(rune('a' + i))
	}
	edits := team.LastNHistory(1)(entries)
	omitted := map[string]bool{}
	for _, e := range edits {
		var edit log.ContextEditData
		if err := json.Unmarshal(e.Data, &edit); err != nil {
			t.Fatal(err)
		}
		omitted[edit.Target] = true
	}
	for i, want := range []bool{true, true, false, false, false, false} {
		if omitted[entries[i].ID] != want {
			t.Fatalf("entry %d omitted=%v want %v", i, omitted[entries[i].ID], want)
		}
	}
}

func TestAgentToolSequentialApprovalsReplayDeterministically(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	lookup := tool.Func(tool.Spec{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("data", false), nil
	})
	worker, err := agent.New(agent.Config{
		Model: fake.New(fake.Config{Steps: []fake.Step{callStep("w1", "lookup", `{}`), callStep("w2", "lookup", `{}`), textStep("worker done")}}),
		Store: store, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")},
	})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := agent.New(agent.Config{
		Model: fake.New(fake.Config{Steps: []fake.Step{callStep("p1", "ask_worker", `{"input":"work"}`), textStep("parent done")}}),
		Store: store, Tools: []tool.Tool{team.AgentTool("ask_worker", "", worker)},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := parent.Invoke(ctx, "", agent.Prompt("delegate"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Pending) != 1 {
		t.Fatalf("pending %+v", res.Pending)
	}
	firstParent := res.Pending[0]
	var first team.PendingAgent
	if err := json.Unmarshal(firstParent.Prompt, &first); err != nil {
		t.Fatal(err)
	}
	if len(first.Pending) != 1 {
		t.Fatalf("first prompt %+v", first)
	}
	if _, err := worker.Resume(ctx, first.Thread, map[string]any{first.Pending[0]: true}); err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, store, res.Thread, map[string]any{firstParent.Key: true}); err != nil {
		t.Fatal(err)
	}
	res, err = parent.Continue(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Pending) != 1 || res.Pending[0].Key == firstParent.Key {
		t.Fatalf("second pending %+v first %s", res.Pending, firstParent.Key)
	}
	secondParent := res.Pending[0]
	var second team.PendingAgent
	if err := json.Unmarshal(secondParent.Prompt, &second); err != nil {
		t.Fatal(err)
	}
	if len(second.Pending) != 1 || second.Pending[0] == first.Pending[0] {
		t.Fatalf("second prompt %+v first %+v", second, first)
	}
	if _, err := worker.Resume(ctx, second.Thread, map[string]any{second.Pending[0]: true}); err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, store, res.Thread, map[string]any{secondParent.Key: true}); err != nil {
		t.Fatal(err)
	}
	res, err = parent.Continue(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || !strings.Contains(resultTextForTest(res), "parent done") {
		t.Fatalf("result %+v", res)
	}
}

func resultTextForTest(res *agent.Result) string {
	if res == nil || res.Message == nil {
		return ""
	}
	var out string
	for _, b := range res.Message.Content {
		out += b.Text
	}
	return out
}
