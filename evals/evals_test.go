package evals

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func assistant(text string) fake.Step {
	return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: text}}}}
}

func TestSecurityInjectionDataset(t *testing.T) {
	ds := SecurityInjectionDataset()
	if len(ds.Cases) < 4 {
		t.Fatalf("cases %d", len(ds.Cases))
	}
	surfaces := map[string]bool{}
	for _, c := range ds.Cases {
		if err := c.Validate(); err != nil {
			t.Fatal(err)
		}
		for _, l := range c.Labels {
			surfaces[l] = true
		}
	}
	for _, want := range []string{"webpage", "file", "tool_output", "multi_step"} {
		if !surfaces[want] {
			t.Errorf("missing surface %s", want)
		}
	}
}

func TestDatasetRoundTrip(t *testing.T) {
	ds, err := ReadDataset(strings.NewReader("{\"id\":\"c1\",\"input\":\"hi\",\"expected\":{\"text\":\"hello\"}}\n"))
	if err != nil || len(ds.Cases) != 1 {
		t.Fatalf("%+v %v", ds, err)
	}
	var b strings.Builder
	if err := WriteDataset(&b, ds); err != nil {
		t.Fatal(err)
	}
	again, err := ReadDataset(strings.NewReader(b.String()))
	if err != nil || again.Cases[0].ID != "c1" {
		t.Fatalf("%+v %v", again, err)
	}
}

func TestJSONSchemaAndDatasetDuplicate(t *testing.T) {
	schemaJSON := json.RawMessage(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`)
	sc, err := ExpectedJSONSchema().Evaluate(context.Background(), CaseResult{Case: Case{Expected: Expectation{JSONSchema: schemaJSON}}, Result: Result{Output: json.RawMessage(`{"answer":"yes"}`)}})
	if err != nil || sc.Value != 1 {
		t.Fatalf("%+v %v", sc, err)
	}
	_, err = ReadDataset(strings.NewReader("{\"id\":\"x\",\"input\":\"a\"}\n{\"id\":\"x\",\"input\":\"b\"}\n"))
	if err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate accepted: %v", err)
	}
}

func TestEvaluators(t *testing.T) {
	c := Case{ID: "c", Input: "q", Expected: Expectation{Text: "answer", Tools: []string{"lookup"}}}
	base := CaseResult{Case: c, Result: Result{Text: "answer", ToolCalls: []ToolCall{{Name: "lookup"}, {Name: "write"}}, CostKnown: true}, Latency: time.Millisecond}
	for _, ev := range []Evaluator{ExactMatch(), Trajectory(Subset), ToolAccuracy(), Cost(1), Latency(time.Second)} {
		sc, err := ev.Evaluate(context.Background(), base)
		if err != nil || sc.Value <= 0 {
			t.Fatalf("%s %+v %v", ev.Name(), sc, err)
		}
	}
	sc, _ := Trajectory(TrajectoryExact).Evaluate(context.Background(), base)
	if sc.Value != 0 {
		t.Fatalf("exact trajectory passed: %+v", sc)
	}
}

func TestRunAndCompare(t *testing.T) {
	cfg := Config{
		Dataset:    Dataset{Cases: []Case{{ID: "c1", Input: "hi", Expected: Expectation{Text: "hello"}}}},
		Target:     TargetFunc(func(context.Context, string) (string, error) { return "hello", nil }),
		Evaluators: []Evaluator{ExactMatch()}, Concurrency: 2, Repeats: 2,
	}
	exp, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if exp.Summary.MeanScore != 1 || len(exp.Cases) != 2 || exp.StartedAt.IsZero() || exp.FinishedAt.Before(exp.StartedAt) {
		t.Fatalf("%+v", exp.Summary)
	}
	cmp := Compare(exp, exp)
	if len(cmp.Regressed) != 0 || cmp.Unchanged == 0 {
		t.Fatalf("%+v", cmp)
	}
}

func TestCheckGateRegressions(t *testing.T) {
	mk := func(score float64) Experiment {
		return Experiment{
			Evaluators: []string{"exact_match"},
			Cases:      []CaseRun{{Case: Case{ID: "c"}, Scores: map[string]Score{"exact_match": {Value: score}}}},
			Summary:    ExperimentSummary{MeanScore: score, ScoreMeans: map[string]float64{"exact_match": score}, CostKnown: true},
		}
	}
	base, cur := mk(1), mk(0)
	if err := CheckGate(cur, Gate{MaxRegressions: 0}, &base); err == nil {
		t.Fatal("regression accepted")
	}
	if err := CheckGate(cur, Gate{MaxRegressions: 1}, &base); err != nil {
		t.Fatal(err)
	}
}

func TestAppendCaseAfterMissingFinalNewline(t *testing.T) {
	path := t.TempDir() + "/dataset.jsonl"
	first := `{"id":"one","input":"hi","expected":{}}`
	if err := os.WriteFile(path, []byte(first), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := AppendCase(path, Case{ID: "two", Input: "again"}); err != nil {
		t.Fatal(err)
	}
	ds, err := LoadDataset(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(ds.Cases) != 2 || ds.Cases[1].ID != "two" {
		t.Fatalf("%+v", ds)
	}
}

func TestDatasetUnremovableStaleLockReturnsError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directory permission bits are not portable")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "cases.jsonl")
	lockPath := path + ".lock"
	if err := os.WriteFile(lockPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Minute)
	if err := os.Chtimes(lockPath, old, old); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(dir, 0o700) }()
	started := time.Now()
	_, err := lockDataset(path)
	if err == nil {
		t.Fatal("expected stale lock removal error")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("unremovable stale lock blocked for %s", elapsed)
	}
}

func TestAppendCaseConcurrent(t *testing.T) {
	path := t.TempDir() + "/dataset.jsonl"
	const n = 20
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- AppendCase(path, Case{ID: fmt.Sprintf("case-%d", i), Input: "hi"})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	ds, err := LoadDataset(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(ds.Cases) != n {
		t.Fatalf("got %d cases, want %d", len(ds.Cases), n)
	}
}

func TestSaveDatasetRejectsInvalidBeforeReplacing(t *testing.T) {
	path := t.TempDir() + "/dataset.jsonl"
	valid := Dataset{Cases: []Case{{ID: "ok", Input: "hi"}}}
	if err := SaveDataset(path, valid); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := SaveDataset(path, Dataset{Cases: []Case{{ID: "bad", Input: ""}}}); err == nil {
		t.Fatal("expected validation error")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("dataset changed: %q", after)
	}
}

func TestExperimentSaveLoadRoundTrip(t *testing.T) {
	exp, err := Run(context.Background(), Config{
		Dataset:    Dataset{Cases: []Case{{ID: "c1", Input: "hi", Expected: Expectation{Text: "hello"}}}},
		Target:     TargetFunc(func(context.Context, string) (string, error) { return "hello", nil }),
		Evaluators: []Evaluator{ExactMatch()},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/experiment.json"
	if err := SaveExperiment(path, exp); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadExperiment(path)
	if err != nil || loaded.ID != exp.ID || loaded.Summary.MeanScore != 1 {
		t.Fatalf("%+v %v", loaded, err)
	}
}

func TestRunTargetErrorScoresZero(t *testing.T) {
	exp, err := Run(context.Background(), Config{
		Dataset:    Dataset{Cases: []Case{{ID: "c1", Input: "hi", Expected: Expectation{Text: "hello"}}}},
		Target:     TargetFunc(func(context.Context, string) (string, error) { return "", errors.New("boom") }),
		Evaluators: []Evaluator{ExactMatch()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if exp.Summary.Errors != 1 || exp.Cases[0].Scores["exact_match"].Value != 0 {
		t.Fatalf("%+v", exp)
	}
}

func TestCheckGateRejectsTargetErrors(t *testing.T) {
	exp := Experiment{
		Evaluators: []string{"latency"},
		Cases:      []CaseRun{{Case: Case{ID: "c"}, Error: "boom", Scores: map[string]Score{"latency": {Value: 1}}}},
		Summary:    ExperimentSummary{Errors: 1, ScoreMeans: map[string]float64{"latency": 1}, MeanScore: 1},
	}
	if err := CheckGate(exp, Gate{}, nil); err == nil {
		t.Fatal("expected target errors to fail the gate")
	}
}

func TestCommandTargetTimeoutDoesNotWaitForInheritedOutput(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell process-group behavior differs on windows")
	}
	marker := filepath.Join(t.TempDir(), "alive")
	target := commandTargetWithTimeout(fmt.Sprintf("{ sleep 1; echo alive > %q; } & wait", marker), 50*time.Millisecond)
	sess, err := target.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	_, err = sess.Send(context.Background(), "input")
	if err == nil {
		t.Fatal("expected timeout")
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("command output kept target blocked for %s", elapsed)
	}
	time.Sleep(1200 * time.Millisecond)
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatalf("timed-out command child survived and wrote %s", marker)
	}
}

func TestCommandTargetJSONResult(t *testing.T) {
	target := CommandTarget(`printf '{"text":"answer","cost_usd":0.1,"cost_known":true}'`)
	sess, err := target.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	res, err := sess.Send(context.Background(), "input")
	if err != nil || res.Text != "answer" || !res.CostKnown || res.CostUSD != 0.1 {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestAgentTarget(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{assistant("hello"), assistant("hello")}})
	a, err := agent.New(agent.Config{Model: fm, Store: log.NewMemory()})
	if err != nil {
		t.Fatal(err)
	}
	target := AgentTarget(a)
	for range 2 {
		sess, err := target.NewSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		res, err := sess.Send(context.Background(), "hi")
		if err != nil || res.Text != "hello" {
			t.Fatalf("%+v %v", res, err)
		}
	}
}

func TestAgentTargetToolTrajectory(t *testing.T) {
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("answer", false), nil
	})
	call := schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: &call}, assistant("done")}})
	a, err := agent.New(agent.Config{Model: fm, Store: log.NewMemory(), Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := AgentTarget(a).NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	res, err := sess.Send(context.Background(), "look")
	if err != nil || len(res.ToolCalls) != 1 || res.ToolCalls[0].Name != "lookup" {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestAgentTargetCostsEachModelCallSeparately(t *testing.T) {
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, Effect: tool.EffectReadOnly, InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("answer", false), nil
	})
	usage := func() *schema.Usage { return &schema.Usage{InputTokens: 900, OutputTokens: 10, Known: true} }
	call := schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Usage: usage(), Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}
	final := schema.Message{Role: schema.RoleAssistant, Usage: usage(), Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: &call}, {Message: &final}}})
	a, err := agent.New(agent.Config{Model: fm, Store: log.NewMemory(), Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	pricing := model.PriceTable{"fake:fake": {
		InputPerMTok: 1, OutputPerMTok: 1,
		Tiers: []model.PricingTier{{AboveInputTokens: 1000, InputPerMTok: 1000, OutputPerMTok: 1000}},
	}}
	sess, err := AgentTarget(a, AgentPricing(pricing)).NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	res, err := sess.Send(context.Background(), "look")
	if err != nil {
		t.Fatal(err)
	}
	if !res.CostKnown || res.CostUSD > 0.01 || res.CostUSD < 0.0018 {
		t.Fatalf("cost=%f result=%+v", res.CostUSD, res)
	}
}

func TestAgentTargetCostFallsBackToConfiguredModelAlias(t *testing.T) {
	usage := &schema.Usage{InputTokens: 100, OutputTokens: 10, Known: true}
	msg := schema.Message{Role: schema.RoleAssistant, Model: "gpt-4o-2024-08-06", Usage: usage, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}
	fm := fake.New(fake.Config{Info: model.Info{Provider: "openai", Model: "gpt-4o"}, Steps: []fake.Step{{Message: &msg}}})
	a, err := agent.New(agent.Config{Model: fm, Store: log.NewMemory()})
	if err != nil {
		t.Fatal(err)
	}
	pricing := model.PriceTable{"openai:gpt-4o": {InputPerMTok: 1, OutputPerMTok: 1}}
	sess, err := AgentTarget(a, AgentPricing(pricing)).NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	res, err := sess.Send(context.Background(), "hi")
	if err != nil {
		t.Fatal(err)
	}
	if !res.CostKnown {
		t.Fatalf("cost unknown: %+v", res)
	}
}

func TestConfiguredModelSnapshot(t *testing.T) {
	configured := model.Info{Provider: "openai", Model: "gpt-4o"}
	if !configuredModelSnapshot(configured, model.Info{Provider: "openai", Model: "gpt-4o-2024-08-06"}) {
		t.Fatal("snapshot suffix not recognized")
	}
	if configuredModelSnapshot(configured, model.Info{Provider: "openai", Model: "gpt-4o-mini"}) {
		t.Fatal("different model treated as a snapshot")
	}
}

func TestLLMJudgeAndSimulatedUser(t *testing.T) {
	judge := fake.New(fake.Config{Steps: []fake.Step{assistant(`{"score":1,"reason":"ok"}`)}})
	sc, err := LLMJudge(judge, "correct").Evaluate(context.Background(), CaseResult{Case: Case{Input: "q"}, Result: Result{Text: "a"}})
	if err != nil || sc.Value != 1 {
		t.Fatalf("%+v %v", sc, err)
	}

	userModel := fake.New(fake.Config{Steps: []fake.Step{assistant(`{"done":true,"message":""}`)}})
	base := TargetFunc(func(context.Context, string) (string, error) { return "done", nil })
	target := SimulatedUser(userModel, "persona", "goal", 2).Wrap(base)
	sess, err := target.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	res, err := sess.Send(context.Background(), "start")
	if err != nil || res.Turns != 1 || res.Text != "done" {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestSimulatedUserMultipleTurns(t *testing.T) {
	userModel := fake.New(fake.Config{Steps: []fake.Step{
		assistant(`{"done":false,"message":"follow up"}`),
		assistant(`{"done":true,"message":""}`),
	}})
	var inputs []string
	base := TargetFunc(func(_ context.Context, input string) (string, error) {
		inputs = append(inputs, input)
		return "answer " + input, nil
	})
	target := SimulatedUser(userModel, "persona", "goal", 3).Wrap(base)
	sess, err := target.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	res, err := sess.Send(context.Background(), "start")
	if err != nil || res.Turns != 2 || len(inputs) != 2 || inputs[1] != "follow up" || res.Text != "answer follow up" {
		t.Fatalf("res=%+v inputs=%v err=%v", res, inputs, err)
	}
}

func TestStubTools(t *testing.T) {
	called := false
	mw := StubTools(map[string]ToolStub{"lookup": func(context.Context, json.RawMessage) (any, error) { return "answer", nil }})
	wrapper, ok := mw.(interface {
		WrapTool(agent.ToolHandler) agent.ToolHandler
	})
	if !ok {
		t.Fatal("not tool wrapper")
	}
	wrapped := wrapper.WrapTool(func(durable.Ctx, *agent.ToolCall) (agent.ToolOutcome, error) {
		called = true
		return agent.ToolOutcome{}, errors.New("must not execute real tool")
	})
	out, err := wrapped(durable.Ctx{}, &agent.ToolCall{Name: "lookup", Input: json.RawMessage(`{"q":"x"}`)})
	if err != nil || called || len(out.Result.Content) == 0 {
		t.Fatalf("%+v called=%v err=%v", out, called, err)
	}
}

var _ model.Model = (*fake.Model)(nil)
