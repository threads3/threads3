package deep_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

func usageText(s string, input, output int64) fake.Step {
	step := text(s)
	step.Message.Usage = &schema.Usage{InputTokens: input, OutputTokens: output, Known: true}
	return step
}

func TestSubAgentUsageRollsUpIntoParentThread(t *testing.T) {
	child := fake.New(fake.Config{
		Info:  model.Info{Provider: "child-provider", Model: "child-model"},
		Steps: []fake.Step{usageText("report", 7, 3)},
	})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect","subagent_type":"worker"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "worker", Description: "works", Model: child,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := a.Invoke(ctx, "usage-rollup", deep.Prompt("go")); err != nil || res.Text() != "done" {
		t.Fatalf("Invoke text=%q err=%v", res.Text(), err)
	}
	entries, err := a.Entries(ctx, "usage-rollup")
	if err != nil {
		t.Fatal(err)
	}
	var copies []log.UsageData
	for _, e := range entries {
		if !log.Usage.Is(e) {
			continue
		}
		d, err := log.Usage.Decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if d.Kind == "subagent" {
			copies = append(copies, d)
		}
	}
	if len(copies) != 1 {
		t.Fatalf("sub-agent usage copies = %d, want 1", len(copies))
	}
	rolled := copies[0]
	if rolled.Thread != "usage-rollup/task/t1" || rolled.Provider != "child-provider" || rolled.Model != "child-model" {
		t.Fatalf("usage attribution %+v", rolled)
	}
	if rolled.Usage.InputTokens != 7 || rolled.Usage.OutputTokens != 3 || !rolled.Usage.Known {
		t.Fatalf("copied usage %+v", rolled.Usage)
	}
}

func TestBudgetIncludesDelegatedTokenUsage(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{usageText("report", 600_000, 0)}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect","subagent_type":"worker"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(),
		deep.WithMiddleware(deep.Budget(deep.BudgetConfig{MaxInputTokens: 500_000})),
		deep.WithSubAgents(deep.SubAgent{Name: "worker", Description: "works", Model: child}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "budget-token-rollup", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	reqs := main.Requests()
	if len(reqs) != 2 {
		t.Fatalf("main model requests = %d, want 2", len(reqs))
	}
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	if last.ID != "budget-wrapup" {
		t.Fatalf("delegated input tokens did not exhaust the budget: %+v", last)
	}
}

func TestBudgetCountsDelegatedModelCallsAsTurns(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{text("report")}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect","subagent_type":"worker"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(),
		deep.WithMiddleware(deep.Budget(deep.BudgetConfig{MaxTurns: 2})),
		deep.WithSubAgents(deep.SubAgent{Name: "worker", Description: "works", Model: child}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "budget-turn-rollup", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	reqs := main.Requests()
	if len(reqs) != 2 {
		t.Fatalf("main model requests = %d, want 2", len(reqs))
	}
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	if last.ID != "budget-wrapup" {
		t.Fatalf("delegated model call did not count toward MaxTurns: %+v", last)
	}
}

func TestBudgetIncludesDelegatedCostUsage(t *testing.T) {
	cat, err := catalog.New([]catalog.Model{{
		Provider: "child-provider", ID: "child-model", Inputs: []catalog.Modality{catalog.ModalityText},
		Price: model.Pricing{InputPerMTok: 1},
	}})
	if err != nil {
		t.Fatal(err)
	}
	child := fake.New(fake.Config{
		Info:  model.Info{Provider: "child-provider", Model: "child-model"},
		Steps: []fake.Step{usageText("report", 1_000_000, 0)},
	})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"inspect","subagent_type":"worker"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(),
		deep.WithMiddleware(deep.Budget(deep.BudgetConfig{
			MaxInputTokens: 2_000_000,
			MaxCostUSD:     0.50,
			Catalog:        cat,
		})),
		deep.WithSubAgents(deep.SubAgent{Name: "worker", Description: "works", Model: child}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "budget-rollup", deep.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	reqs := main.Requests()
	if len(reqs) != 2 {
		t.Fatalf("main model requests = %d, want 2", len(reqs))
	}
	second := reqs[1]
	if second.ToolChoice != "none" || len(second.Tools) != 0 {
		t.Fatalf("budget wrap-up request tools=%d choice=%q", len(second.Tools), second.ToolChoice)
	}
	last := second.Messages[len(second.Messages)-1]
	if last.ID != "budget-wrapup" || !strings.Contains(schema.Text(last.Content), "budget is exhausted") {
		t.Fatalf("second request did not include budget wrap-up: %+v", last)
	}
}

func TestModelFallbackAttributesBackupModel(t *testing.T) {
	primary := fake.New(fake.Config{
		Info:  model.Info{Provider: "primary-provider", Model: "primary-model"},
		Steps: []fake.Step{{Err: schema.Errorf(schema.CodeProviderUnavailable, "primary down")}},
	})
	backup := fake.New(fake.Config{
		Info:  model.Info{Provider: "backup-provider", Model: "backup-model"},
		Steps: []fake.Step{text("rescued")},
	})
	a, err := deep.New(primary, deep.WithoutGeneralPurpose(), deep.WithMiddleware(deep.ModelFallback(backup)))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "fallback-attribution", deep.Prompt("go"))
	if err != nil || res.Text() != "rescued" {
		t.Fatalf("Invoke text=%q err=%v", res.Text(), err)
	}
	entries, err := a.Entries(ctx, "fallback-attribution")
	if err != nil {
		t.Fatal(err)
	}
	var rescued *schema.Message
	for i := range entries {
		if !log.Message.Is(entries[i]) {
			continue
		}
		m, err := log.Message.Decode(entries[i])
		if err != nil {
			t.Fatal(err)
		}
		if m.Role == schema.RoleAssistant && schema.Text(m.Content) == "rescued" {
			cp := m
			rescued = &cp
		}
	}
	if rescued == nil {
		t.Fatal("committed backup assistant message not found")
	}
	if rescued.Provider != "backup-provider" || rescued.Model != "backup-model" {
		t.Fatalf("fallback attribution provider=%q model=%q", rescued.Provider, rescued.Model)
	}
}

func TestModelFallbackDoesNotRetryAfterPartialOutput(t *testing.T) {
	primary := fake.New(fake.Config{Steps: []fake.Step{{
		Deltas: []model.StreamEvent{{Type: model.EventTextDelta, Delta: "partial"}},
		Err:    schema.Errorf(schema.CodeProviderUnavailable, "stream cut off"),
	}}})
	backup := fake.New(fake.Config{Steps: []fake.Step{text("duplicate?")}})
	a, err := deep.New(primary, deep.WithoutGeneralPurpose(), deep.WithMiddleware(deep.ModelFallback(backup)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "fallback-partial", deep.Prompt("go")); err == nil {
		t.Fatal("Invoke succeeded after a truncated primary stream")
	}
	if got := len(backup.Requests()); got != 0 {
		t.Fatalf("backup requests after partial output = %d, want 0", got)
	}
}

func TestSubAgentUsageRollupDoesNotDuplicateSchemaRetries(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{
		usageText("not json", 5, 1),
		usageText(`{"score":1}`, 7, 2),
	}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"rate","subagent_type":"critic","response_schema":{"type":"object","required":["score"],"properties":{"score":{"type":"integer"}}}}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "critic", Description: "rates", Model: child,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := a.Invoke(ctx, "usage-schema-retry", deep.Prompt("go")); err != nil || res.Text() != "done" {
		t.Fatalf("Invoke text=%q err=%v", res.Text(), err)
	}
	entries, err := a.Entries(ctx, "usage-schema-retry")
	if err != nil {
		t.Fatal(err)
	}
	copies := 0
	var input int64
	for _, e := range entries {
		if !log.Usage.Is(e) {
			continue
		}
		d, err := log.Usage.Decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if d.Kind == "subagent" {
			copies++
			input += d.Usage.InputTokens
		}
	}
	if copies != 2 || input != 12 {
		t.Fatalf("usage copies=%d input=%d, want 2 copies and 12 input tokens", copies, input)
	}
}

func TestModelFallbackUsesCapabilityMissingAsFallbackable(t *testing.T) {
	primary := fake.New(fake.Config{Steps: []fake.Step{{Err: schema.Errorf(schema.CodeCapabilityMissing, "no vision")}}})
	backup := fake.New(fake.Config{Steps: []fake.Step{text("capable")}})
	a, err := deep.New(primary, deep.WithoutGeneralPurpose(), deep.WithMiddleware(deep.ModelFallback(backup)))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "fallback-capability", deep.Prompt("go"))
	if err != nil || res.Text() != "capable" {
		t.Fatalf("Invoke text=%q err=%v", res.Text(), err)
	}
	if got := len(backup.Requests()); got != 1 {
		t.Fatalf("backup requests = %d, want 1", got)
	}
}

func TestReusedTaskCallIDDoesNotCopyChildUsageTwice(t *testing.T) {
	child := fake.New(fake.Config{Steps: []fake.Step{usageText("first report", 7, 3)}})
	main := fake.New(fake.Config{Steps: []fake.Step{
		call("t1", "task", `{"description":"first","subagent_type":"worker"}`),
		call("t1", "task", `{"description":"second","subagent_type":"worker"}`),
		text("done"),
	}})
	a, err := deep.New(main, deep.WithoutGeneralPurpose(), deep.WithSubAgents(deep.SubAgent{
		Name: "worker", Description: "works", Model: child,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := a.Invoke(ctx, "usage-reused-call", deep.Prompt("go")); err != nil || res.Text() != "done" {
		t.Fatalf("Invoke text=%q err=%v", res.Text(), err)
	}
	entries, err := a.Entries(ctx, "usage-reused-call")
	if err != nil {
		t.Fatal(err)
	}
	copies := 0
	var input int64
	for _, e := range entries {
		if !log.Usage.Is(e) {
			continue
		}
		d, err := log.Usage.Decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if d.Kind == "subagent" {
			copies++
			input += d.Usage.InputTokens
		}
	}
	if copies != 1 || input != 7 {
		t.Fatalf("usage copies=%d input=%d, want 1 copy and 7 input tokens", copies, input)
	}
}

type structuredBudgetAnswer struct {
	City string `json:"city"`
}

func TestStructuredOutputReminderDoesNotResetBudget(t *testing.T) {
	m := fake.New(fake.Config{
		Capabilities: model.Capabilities{StructuredOutput: true},
		Steps: []fake.Step{
			usageText("not json", 100, 0),
			usageText(`{"city":"Rome"}`, 1, 0),
		},
	})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithOutput[structuredBudgetAnswer](),
		deep.WithMiddleware(deep.Budget(deep.BudgetConfig{MaxInputTokens: 50})))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "budget-output-reminder", deep.Prompt("weather")); err != nil {
		t.Fatal(err)
	}
	reqs := m.Requests()
	if len(reqs) != 2 {
		t.Fatalf("model requests = %d, want 2", len(reqs))
	}
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	if last.ID != "budget-wrapup" {
		t.Fatalf("structured-output correction reset the exhausted budget: %+v", last)
	}
}

func usageCall(id, name, input string, inputTokens, outputTokens int64) fake.Step {
	step := call(id, name, input)
	step.Message.Usage = &schema.Usage{InputTokens: inputTokens, OutputTokens: outputTokens, Known: true}
	return step
}

func TestSteeringOpensNewBudgetBoundaryBeforeModelSeesIt(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		usageCall("w1", "write_file", `{"file_path":"/note.txt","content":"x"}`, 100, 0),
		text("done"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithInterruptOn("write_file"),
		deep.WithMiddleware(deep.Budget(deep.BudgetConfig{MaxInputTokens: 50})))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "budget-steer", deep.Prompt("write"))
	if err != nil {
		t.Fatal(err)
	}
	if !res.Interrupted() {
		t.Fatalf("write did not pause for approval: %+v", res)
	}
	if err := a.Steer(ctx, "budget-steer", schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "steer the continuation"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Resume(ctx, "budget-steer", deep.ApproveAll(res)); err != nil {
		t.Fatal(err)
	}
	reqs := m.Requests()
	if len(reqs) != 2 {
		t.Fatalf("model requests = %d, want 2", len(reqs))
	}
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	if schema.Text(last.Content) != "steer the continuation" {
		t.Fatalf("old budget overrode steering; last request message %+v", last)
	}
}

func TestBudgetExhaustionCommittedWithWrapup(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{
		usageCall("inspect", "ls", `{"path":"/"}`, 15, 7),
		usageText("partial", 12, 3),
		text("normal reply mentioning budget exhaustion"),
	}})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(),
		deep.WithMiddleware(deep.Budget(deep.BudgetConfig{MaxOutputTokens: 7})))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	const thread = "exhausted-log"
	for _, prompt := range []string{"inspect", "new question"} {
		if _, err := a.Invoke(ctx, thread, deep.Prompt(prompt)); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := a.Entries(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for i, e := range entries {
		if !deep.BudgetExhausted.Is(e) {
			continue
		}
		seen++
		d, err := deep.BudgetExhausted.Decode(e)
		if err != nil || d.Reason != "output_tokens" || d.Limit != 7 || d.Used != 7 {
			t.Fatalf("budget exhaustion = %+v, %v", d, err)
		}
		if i+1 >= len(entries) || !log.Message.Is(entries[i+1]) {
			t.Fatal("no wrap-up reply after exhaustion")
		}
		reply, err := log.Message.Decode(entries[i+1])
		if err != nil || reply.Role != schema.RoleAssistant || schema.Text(reply.Content) != "partial" {
			t.Fatalf("wrong wrap-up reply = %+v, %v", reply, err)
		}
	}
	if seen != 1 {
		t.Fatalf("budget entries = %d, want one across both runs", seen)
	}
}

// An inner middleware may guide the current turn using exactly the same
// accounting as enforcement, without adding another durable branch scan.
func TestBudgetUsageOfModelStep(t *testing.T) {
	if _, ok := deep.BudgetUsageOf(t.Context()); ok {
		t.Fatal("no budget installed")
	}
	initial := usageCall("inspect", "ls", `{"path":"/"}`, 12, 7)
	initial.Message.Usage.ReasoningTokens = 3
	initial.Message.Usage.CacheReadTokens = 40
	initial.Message.Usage.CacheWriteTokens = 4
	m := fake.New(fake.Config{Steps: []fake.Step{initial, usageText("partial", 17, 2), text("next")}})
	var seen []deep.BudgetUsage
	observer := agent.MiddlewareFuncs("observe_budget", agent.MiddlewareOptions{
		WrapModel: func(next agent.ModelHandler) agent.ModelHandler {
			return func(call context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
				usage, ok := deep.BudgetUsageOf(call)
				if !ok {
					t.Error("inner middleware did not see budget")
				}
				seen = append(seen, usage)
				usage.Turns = 99
				again, _ := deep.BudgetUsageOf(call)
				if again.Turns != seen[len(seen)-1].Turns {
					t.Error("observer mutated budget")
				}
				return next(call, req)
			}
		},
	})
	a, err := deep.New(m, deep.WithoutGeneralPurpose(), deep.WithMiddleware(deep.Budget(deep.BudgetConfig{MaxOutputTokens: 7}), observer))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	for _, prompt := range []string{"inspect", "follow up"} {
		if _, err := a.Invoke(t.Context(), "budget-observer", deep.Prompt(prompt)); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != 3 || seen[0].Turns != 0 || seen[1].Turns != 1 || seen[1].InputTokens != 56 ||
		seen[1].OutputTokens != 7 || seen[1].StartedAt.IsZero() || seen[2].Turns != 0 || seen[2].InputTokens != 0 || seen[2].OutputTokens != 0 {
		t.Fatalf("got %+v", seen)
	}
	if m.Requests()[1].ToolChoice != "none" {
		t.Fatal("observation changed enforcement")
	}
}
