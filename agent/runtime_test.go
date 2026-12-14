package agent_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"errors"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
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

func messageText(m *schema.Message) string {
	if m == nil {
		return ""
	}
	var out []string
	for _, b := range m.Content {
		if b.Type == schema.BlockText {
			out = append(out, b.Text)
		}
	}
	return strings.Join(out, "")
}

func TestPersistentThreadAcceptsMultipleInputs(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("one"), textStep("two")}})
	a, err := agent.New(agent.Config{Model: fm})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("first"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || messageText(res.Message) != "one" {
		t.Fatalf("first result: %+v text=%q", res, messageText(res.Message))
	}
	res, err = a.Invoke(ctx, res.Thread, agent.Prompt("second"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || messageText(res.Message) != "two" {
		t.Fatalf("second result: %+v text=%q", res, messageText(res.Message))
	}
	reqs := fm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d", len(reqs))
	}
	var roles []string
	var texts []string
	for _, m := range reqs[1].Messages {
		roles = append(roles, string(m.Role))
		m := m
		texts = append(texts, messageText(&m))
	}
	if strings.Join(roles, ",") != "user,assistant,user" || strings.Join(texts, "|") != "first|one|second" {
		t.Fatalf("second request messages roles=%v texts=%v", roles, texts)
	}
}

func TestKeyedInputRetryDoesNotStartDuplicateTurn(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("one"), textStep("two")}})
	a, err := agent.New(agent.Config{Model: fm})
	if err != nil {
		t.Fatal(err)
	}
	in := agent.Prompt("same")
	in.Key = "run-1"
	res, err := a.Invoke(ctx, "keyed", in)
	if err != nil {
		t.Fatal(err)
	}
	res, err = a.Invoke(ctx, res.Thread, in)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(fm.Requests()); got != 1 {
		t.Fatalf("keyed retry started a new turn: requests=%d", got)
	}
	if messageText(res.Message) != "one" {
		t.Fatalf("retry result %+v", res)
	}
	in.Key = "run-2"
	if _, err := a.Invoke(ctx, res.Thread, in); err != nil {
		t.Fatal(err)
	}
	if got := len(fm.Requests()); got != 2 {
		t.Fatalf("new key did not start a new turn: requests=%d", got)
	}
}

func TestKeyedInputRetryReturnsItsOwnTurn(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("one"), textStep("two")}})
	a, err := agent.New(agent.Config{Model: fm})
	if err != nil {
		t.Fatal(err)
	}
	first := agent.Prompt("first")
	first.Key = "run-1"
	res, err := a.Invoke(ctx, "keyed-history", first)
	if err != nil {
		t.Fatal(err)
	}
	second := agent.Prompt("second")
	second.Key = "run-2"
	if _, err := a.Invoke(ctx, res.Thread, second); err != nil {
		t.Fatal(err)
	}
	res, err = a.Invoke(ctx, res.Thread, first)
	if err != nil {
		t.Fatal(err)
	}
	if messageText(res.Message) != "one" {
		t.Fatalf("retry returned %+v", res.Message)
	}
	if got := len(fm.Requests()); got != 2 {
		t.Fatalf("keyed retry started a new turn: requests=%d", got)
	}
}

func TestKeyedInputRetryAfterResumeDoesNotConflict(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("one"), textStep("two")}})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Model: fm, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "keyed-resume", agent.Prompt("first"))
	if err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, store, res.Thread, map[string]any{"agent/input/0": map[string]any{
		"key":      "run-2",
		"messages": agent.Prompt("second").Messages,
	}}); err != nil {
		t.Fatal(err)
	}
	in := agent.Prompt("second")
	in.Key = "run-2"
	if _, err := a.Invoke(ctx, res.Thread, in); err != nil {
		t.Fatal(err)
	}
	if got := len(fm.Requests()); got != 2 {
		t.Fatalf("resumed keyed input did not continue exactly once: requests=%d", got)
	}
}

func TestIdempotentToolRunsExactlyOnceAcrossReplay(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, Effect: tool.EffectReadOnly,
		InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("answer", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "lookup", `{}`), textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("look"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || messageText(res.Message) != "done" || calls.Load() != 1 {
		t.Fatalf("result %+v calls=%d text=%q", res, calls.Load(), messageText(res.Message))
	}
	if _, err := a.Continue(ctx, res.Thread); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || len(fm.Requests()) != 2 {
		t.Fatalf("replay reran work: calls=%d requests=%d", calls.Load(), len(fm.Requests()))
	}
	req := fm.Requests()[1]
	var saw bool
	for _, m := range req.Messages {
		for _, b := range m.Content {
			if b.Type == schema.BlockToolResult && b.ToolCallID == "c1" && b.ToolName == "lookup" && len(b.Content) == 1 && b.Content[0].Text == "answer" {
				saw = true
			}
		}
	}
	if !saw {
		t.Fatalf("second model request has no ordered tool result: %+v", req.Messages)
	}
}

func TestJSONLRestartReplaysWithoutRerunningWork(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := log.NewJSONL(dir)
	var calls atomic.Int32
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, Effect: tool.EffectReadOnly,
		InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("stored answer", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "lookup", `{}`), textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("look"))
	if err != nil {
		t.Fatal(err)
	}
	restartedModel := fake.New(fake.Config{})
	restarted, err := agent.New(agent.Config{Model: restartedModel, Tools: []tool.Tool{lookup}, Store: st})
	if err != nil {
		t.Fatal(err)
	}
	res, err = restarted.Continue(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || messageText(res.Message) != "done" || calls.Load() != 1 || len(restartedModel.Requests()) != 0 {
		t.Fatalf("restart result %+v calls=%d requests=%d", res, calls.Load(), len(restartedModel.Requests()))
	}
}

func TestApprovalPausesBeforeToolAndResumeContinues(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, Effect: tool.EffectReadOnly,
		InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("approved answer", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "lookup", `{}`), textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("look"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || calls.Load() != 0 || len(res.Pending) != 1 {
		t.Fatalf("paused result %+v calls=%d", res, calls.Load())
	}
	key := res.Pending[0].Key
	res, err = a.Resume(ctx, res.Thread, map[string]any{key: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || messageText(res.Message) != "done" || calls.Load() != 1 {
		t.Fatalf("resumed result %+v calls=%d text=%q", res, calls.Load(), messageText(res.Message))
	}
	if _, err := a.Continue(ctx, res.Thread); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || len(fm.Requests()) != 2 {
		t.Fatalf("replay reran work: calls=%d requests=%d", calls.Load(), len(fm.Requests()))
	}
}

func TestResultUsageSurvivesInvocationError(t *testing.T) {
	step := callStep("c1", "lookup", `{}`)
	step.Message.Usage = &schema.Usage{InputTokens: 3, OutputTokens: 4, Known: true}
	step.Message.Content = append(step.Message.Content, step.Message.Content[0])
	fm := fake.New(fake.Config{Steps: []fake.Step{step}})
	a, err := agent.New(agent.Config{Model: fm})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(context.Background(), "", agent.Prompt("start"))
	if err == nil {
		t.Fatal("duplicate tool call accepted")
	}
	if res == nil || res.Usage == nil || res.Usage.InputTokens != 3 || res.Usage.OutputTokens != 4 {
		t.Fatalf("error result usage %+v", res)
	}
}

func TestResultUsageCountsOnlyExecutedModels(t *testing.T) {
	ctx := context.Background()
	step := callStep("c1", "lookup", `{}`)
	step.Message.Usage = &schema.Usage{InputTokens: 3, OutputTokens: 4, Known: true}
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	fm := fake.New(fake.Config{Steps: []fake.Step{step}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, MaxTurns: 1})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("not paused for more turns: %+v", res)
	}
	if res.Usage == nil || res.Usage.InputTokens != 3 || res.Usage.OutputTokens != 4 {
		t.Fatalf("initial usage %+v", res.Usage)
	}
	res, err = a.Resume(ctx, res.Thread, map[string]any{res.Pending[0].Key: false})
	if err != nil {
		t.Fatal(err)
	}
	if res.Usage != nil {
		t.Fatalf("memoized replay counted usage: %+v", res.Usage)
	}
	res, err = a.Continue(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if res.Usage != nil {
		t.Fatalf("continue counted replayed usage: %+v", res.Usage)
	}
}

func TestStreamCancellationPreservesExecutedUsage(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	step := callStep("c1", "lookup", `{}`)
	step.Message.Usage = &schema.Usage{InputTokens: 3, OutputTokens: 4, Known: true}
	started := make(chan struct{})
	release := make(chan struct{})
	toolDone := make(chan struct{})
	var closeStarted, closeToolDone sync.Once
	lookup := tool.Func(tool.Spec{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			closeStarted.Do(func() { close(started) })
			<-release
			closeToolDone.Do(func() { close(toolDone) })
			return tool.TextResult("answer", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{step, textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}

	// Cancel after the first model response has committed but while the tool is
	// still executing. The stream's cancellation path used to return before the
	// invocation outcome was available; completed model usage must nevertheless
	// remain visible instead of making the canceled segment look free.
	go func() {
		<-started
		cancel()
	}()
	var result *agent.Result
	var streamErr error
	for ev, err := range a.Stream(ctx, "cancel-usage", agent.Prompt("start")) {
		if ev.Kind == agent.EventResult {
			result, streamErr = ev.Result, err
		}
	}
	close(release)
	select {
	case <-toolDone:
	case <-time.After(2 * time.Second):
		t.Fatal("tool did not finish after the stream was released")
	}
	if streamErr == nil {
		t.Fatal("canceled stream finished without the cancellation error")
	}
	if result == nil || result.Usage == nil || result.Usage.InputTokens != 3 || result.Usage.OutputTokens != 4 || !result.Usage.Known {
		t.Fatalf("canceled stream usage %+v err=%v, want the completed model call preserved", result, streamErr)
	}
}

func TestNestedInvocationUsageIsIsolated(t *testing.T) {
	ctx := context.Background()
	childStep := textStep("child")
	childStep.Message.Usage = &schema.Usage{InputTokens: 5, OutputTokens: 6, Known: true}
	childModel := fake.New(fake.Config{Steps: []fake.Step{childStep}})
	child, err := agent.New(agent.Config{Model: childModel})
	if err != nil {
		t.Fatal(err)
	}

	var childUsage *schema.Usage
	delegate := tool.Func(tool.Spec{Name: "delegate", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			res, err := child.Invoke(ctx, "nested-usage-child", agent.Prompt("child"))
			if res != nil {
				childUsage = res.Usage
			}
			if err != nil {
				return tool.Result{}, err
			}
			return tool.TextResult("child done", false), nil
		})
	parentCall := callStep("p1", "delegate", `{}`)
	parentCall.Message.Usage = &schema.Usage{InputTokens: 3, OutputTokens: 4, Known: true}
	parentDone := textStep("parent done")
	parentDone.Message.Usage = &schema.Usage{InputTokens: 1, OutputTokens: 1, Known: true}
	parentModel := fake.New(fake.Config{Steps: []fake.Step{parentCall, parentDone}})
	parent, err := agent.New(agent.Config{Model: parentModel, Tools: []tool.Tool{delegate}})
	if err != nil {
		t.Fatal(err)
	}

	// Nested agent invocations are separate invocations even though tools inherit
	// the parent context. The child must not observe the parent's already
	// accumulated usage, and the parent must not absorb child usage unless the
	// delegating tool explicitly reports that rollup with ReportUsage.
	res, err := parent.Invoke(ctx, "nested-usage-parent", agent.Prompt("parent"))
	if err != nil {
		t.Fatal(err)
	}
	if childUsage == nil || childUsage.InputTokens != 5 || childUsage.OutputTokens != 6 {
		t.Fatalf("nested child usage %+v, want only the child model call", childUsage)
	}
	if res.Usage == nil || res.Usage.InputTokens != 4 || res.Usage.OutputTokens != 5 {
		t.Fatalf("parent usage %+v, want only the two parent model calls", res.Usage)
	}
}

func TestOrdinaryInputMessageIDsAreNotSteeringKeys(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("first"), textStep("second")}})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Model: fm, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "ordinary-input-id", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	ordinary := schema.Message{ID: "shared-client-id", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "ordinary input"}}}
	if err := durable.Resume(ctx, store, res.Thread, map[string]any{"agent/input/0": []schema.Message{ordinary}}); err != nil {
		t.Fatal(err)
	}
	steer := schema.Message{ID: ordinary.ID, Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "steering guidance"}}}
	if err := a.Steer(ctx, res.Thread, steer); err != nil {
		t.Fatalf("ordinary input message ID blocked distinct steering: %v", err)
	}
	if _, err := a.Continue(ctx, res.Thread); err != nil {
		t.Fatal(err)
	}
	reqs := fm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d", len(reqs))
	}
	texts := map[string]int{}
	for _, m := range reqs[1].Messages {
		for _, b := range m.Content {
			if m.Role == schema.RoleUser && b.Type == schema.BlockText {
				texts[b.Text]++
			}
		}
	}
	if texts["ordinary input"] != 1 || texts["steering guidance"] != 1 {
		t.Fatalf("ordinary input and steering should both reach the model once: %+v", texts)
	}
}

func TestHistoricalSteeringIDConflictDoesNotBlockFreshSteering(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("first")}})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Model: fm, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "historical-steering-conflict", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := store.Open(ctx, res.Thread, log.ReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"legacy one", "legacy two"} {
		raw, err := json.Marshal(schema.Message{ID: "legacy-shared", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: text}}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Append(ctx, log.Entry{Type: "agent.inbox", Data: raw}); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	fresh := schema.Message{ID: "fresh-steering", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "fresh guidance"}}}
	if err := a.Steer(ctx, res.Thread, fresh); err != nil {
		t.Fatalf("historical conflict blocked fresh steering ID: %v", err)
	}
	emptyID := schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "unkeyed guidance"}}}
	if err := a.Steer(ctx, res.Thread, emptyID); err == nil {
		t.Fatal("a second input-wait answer unexpectedly succeeded; test setup no longer exercises the same state")
	} else if !errors.Is(err, schema.CodeStateConflict) {
		t.Fatalf("unkeyed follow-up error = %v", err)
	}
}

func TestSteeringMessageIDMakesRetriesIdempotent(t *testing.T) {
	ctx := context.Background()
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "lookup", `{}`), textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("not paused for approval: %+v", res)
	}
	steer := schema.Message{ID: "client-steer-1", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "steer"}}}
	if err := a.Steer(ctx, res.Thread, steer); err != nil {
		t.Fatal(err)
	}
	// A transport retry after an outcome-unknown response must not become a
	// second user instruction once the first inbox write is durable.
	if err := a.Steer(ctx, res.Thread, steer); err != nil {
		t.Fatalf("exact steering retry: %v", err)
	}
	conflict := steer
	conflict.Content = []schema.Block{{Type: schema.BlockText, Text: "different"}}
	if err := a.Steer(ctx, res.Thread, conflict); !errors.Is(err, schema.CodeStateConflict) {
		t.Fatalf("conflicting steering ID error = %v", err)
	}
	res, err = a.Resume(ctx, res.Thread, map[string]any{res.Pending[0].Key: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("after resume: %+v", res)
	}
	countResumes := func() int {
		entries, err := a.Entries(ctx, res.Thread)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, e := range entries {
			if log.Resume.Is(e) {
				count++
			}
		}
		return count
	}
	resumesBeforeRetry := countResumes()
	if err := a.Steer(ctx, res.Thread, steer); err != nil {
		t.Fatalf("exact steering retry after inbox consumption: %v", err)
	}
	if got := countResumes(); got != resumesBeforeRetry {
		t.Fatalf("consumed steering retry answered the next input wait: resumes %d -> %d", resumesBeforeRetry, got)
	}
	reqs := fm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d", len(reqs))
	}
	count := 0
	for _, m := range reqs[1].Messages {
		for _, b := range m.Content {
			if m.Role == schema.RoleUser && b.Type == schema.BlockText && b.Text == "steer" {
				count++
			}
		}
	}
	if count != 1 {
		t.Fatalf("steering text appears %d times in second model request: %+v", count, reqs[1].Messages)
	}
}

func TestSteeringRetryAfterInputWaitAnswerIsIdempotent(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("first"), textStep("second")}})
	a, err := agent.New(agent.Config{Model: fm})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "steer-idle", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("initial result %+v", res)
	}
	steer := schema.Message{ID: "client-steer-idle", Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "next"}}}
	if err := a.Steer(ctx, res.Thread, steer); err != nil {
		t.Fatal(err)
	}
	if err := a.Steer(ctx, res.Thread, steer); err != nil {
		t.Fatalf("exact input-wait steering retry: %v", err)
	}
	res, err = a.Continue(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("continued result %+v", res)
	}
	reqs := fm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d", len(reqs))
	}
	count := 0
	for _, m := range reqs[1].Messages {
		for _, b := range m.Content {
			if m.Role == schema.RoleUser && b.Type == schema.BlockText && b.Text == "next" {
				count++
			}
		}
	}
	if count != 1 {
		t.Fatalf("input-wait steering text appears %d times: %+v", count, reqs[1].Messages)
	}
}

func TestSteeringEntersNextModelRequestOnce(t *testing.T) {
	ctx := context.Background()
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "lookup", `{}`), textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("not paused for approval: %+v", res)
	}
	if err := a.Steer(ctx, res.Thread, schema.Message{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "steer"}}}); err != nil {
		t.Fatal(err)
	}
	res, err = a.Resume(ctx, res.Thread, map[string]any{res.Pending[0].Key: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("after resume: %+v", res)
	}
	reqs := fm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d", len(reqs))
	}
	var kinds []string
	for _, m := range reqs[1].Messages {
		for _, b := range m.Content {
			switch b.Type {
			case schema.BlockText:
				kinds = append(kinds, string(m.Role)+"/"+b.Text)
			case schema.BlockToolUse:
				kinds = append(kinds, "call")
			case schema.BlockToolResult:
				kinds = append(kinds, "result")
			}
		}
	}
	joined := strings.Join(kinds, ",")
	if joined != "user/start,call,result,user/steer" {
		t.Fatalf("unexpected second request order %s: %+v", joined, reqs[1].Messages)
	}
	if _, err := a.Continue(ctx, res.Thread); err != nil {
		t.Fatal(err)
	}
	if len(fm.Requests()) != 2 {
		t.Fatalf("replay duplicated steering or reran model: requests=%d", len(fm.Requests()))
	}
}

var errInjected = errors.New("injected crash")

type injectStore struct {
	base log.Store
	left int
	mu   sync.Mutex
}

func (s *injectStore) Create(ctx context.Context, h log.Header) (log.Handle, error) {
	wh, err := s.base.Create(ctx, h)
	if err != nil {
		return nil, err
	}
	return &injectHandle{Handle: wh, store: s}, nil
}
func (s *injectStore) Open(ctx context.Context, id string, access log.Access) (log.Handle, error) {
	wh, err := s.base.Open(ctx, id, access)
	if err != nil {
		return nil, err
	}
	return &injectHandle{Handle: wh, store: s}, nil
}
func (s *injectStore) Stat(ctx context.Context, id string) (log.Info, error) {
	return s.base.Stat(ctx, id)
}
func (s *injectStore) List(ctx context.Context) ([]log.Info, error) { return s.base.List(ctx) }
func (s *injectStore) Delete(ctx context.Context, id string) error  { return s.base.Delete(ctx, id) }

type injectHandle struct {
	log.Handle
	store *injectStore
	once  sync.Once
}

func (h *injectHandle) Append(ctx context.Context, es ...log.Entry) ([]log.Entry, error) {
	h.store.mu.Lock()
	if h.store.left == 0 {
		h.store.mu.Unlock()
		h.once.Do(func() { h.Handle.Close() })
		return nil, errInjected
	}
	h.store.left--
	h.store.mu.Unlock()
	return h.Handle.Append(ctx, es...)
}
func (h *injectHandle) Close() error {
	var err error
	h.once.Do(func() { err = h.Handle.Close() })
	return err
}

func TestUneditedToolInputIsNotDuplicatedInDurableOutcomes(t *testing.T) {
	ctx := context.Background()
	payload := strings.Repeat("unedited-payload-", 32)
	echo := tool.Func(tool.Spec{Name: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, tool.Call) (tool.Result, error) {
		return tool.TextResult("fixed output", false), nil
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		callStep("c1", "echo", `{"text":"`+payload+`"}`),
		textStep("done"),
	}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{echo}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Run(ctx, "run")
	if err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	var raw strings.Builder
	for _, entry := range entries {
		raw.Write(entry.Data)
	}
	// The payload legitimately appears in the memoized model response and in the
	// visible assistant tool_use message. Any additional occurrence means the
	// execution outcome journal duplicated the same unedited input.
	if count := strings.Count(raw.String(), payload); count != 2 {
		t.Fatalf("unedited input appears %d times in durable log; want model+message copies only", count)
	}
}

func TestNonIdempotentToolOutcomeUnknownReconcilesWithoutRerun(t *testing.T) {
	ctx := context.Background()
	base := log.NewMemory()
	injected := &injectStore{base: base, left: 7} // version, input, max-turns, model, go, tool-start, effect(started); crash on effect(finished)
	var calls atomic.Int32
	charge := tool.Func(tool.Spec{Name: "charge", Effect: tool.EffectExternalWrite,
		InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("charged", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "charge", `{}`), textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{charge}, Store: injected, SnapshotEvery: -1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.Invoke(ctx, "t", agent.Prompt("charge"))
	if !errors.Is(err, errInjected) {
		t.Fatalf("first invoke error = %v, want injected crash", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("tool calls before recovery = %d", calls.Load())
	}
	fm2 := fake.New(fake.Config{Steps: []fake.Step{textStep("done")}})
	recovered, err := agent.New(agent.Config{Model: fm2, Tools: []tool.Tool{charge}, Store: base, SnapshotEvery: -1})
	if err != nil {
		t.Fatal(err)
	}
	res, err := recovered.Continue(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusOutcomeUnknown || len(res.Pending) != 1 {
		t.Fatalf("recovery result %+v", res)
	}
	res, err = recovered.Reconcile(ctx, "t", res.Pending[0].Key, durable.Verdict{Applied: true, Result: tool.TextResult("charged", false)})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || messageText(res.Message) != "done" || calls.Load() != 1 {
		t.Fatalf("reconciled result %+v calls=%d text=%q", res, calls.Load(), messageText(res.Message))
	}
}

type testAnswer struct {
	City string `json:"city"`
}

var answerSchema = json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`)

func TestStructuredOutputToolStrategy(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", agent.OutputName, `{"city":"Oslo"}`)}})
	a, err := agent.New(agent.Config{Model: fm, Output: &agent.OutputSpec{Schema: answerSchema}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("weather"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := agent.Output[testAnswer](res)
	if err != nil || out.City != "Oslo" {
		t.Fatalf("output %+v %v", out, err)
	}
	if len(fm.Requests()) != 1 {
		t.Fatalf("requests = %d, output tool should end the turn", len(fm.Requests()))
	}
}

func TestStructuredOutputProviderStrategyRetriesText(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Capabilities: model.Capabilities{StructuredOutput: true},
		Steps: []fake.Step{textStep("not json"), textStep(`{"city":"Rome"}`)}})
	a, err := agent.New(agent.Config{Model: fm, Output: &agent.OutputSpec{Schema: answerSchema}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("weather"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := agent.Output[testAnswer](res)
	if err != nil || out.City != "Rome" {
		t.Fatalf("output %+v %v", out, err)
	}
	reqs := fm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d", len(reqs))
	}
	if reqs[0].ResponseFormat == nil || len(reqs[0].Tools) != 0 {
		t.Fatalf("provider strategy not applied: %+v", reqs[0])
	}
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	if last.Role != schema.RoleUser || !strings.Contains(messageText(&last), "structured answer") {
		t.Fatalf("second request missing reminder: %+v", reqs[1].Messages)
	}
}

func TestStreamYieldsDeltasMessagesAndResult(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("hello")}})
	a, err := agent.New(agent.Config{Model: fm})
	if err != nil {
		t.Fatal(err)
	}
	var kinds []agent.EventKind
	var delta, final string
	var messages int
	for ev, err := range a.Stream(ctx, "named-stream", agent.Prompt("hi")) {
		if err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, ev.Kind)
		switch ev.Kind {
		case agent.EventTextDelta:
			delta += ev.Delta
		case agent.EventMessage:
			messages++
		case agent.EventResult:
			final = messageText(ev.Result.Message)
		}
	}
	if delta != "hello" || final != "hello" || messages < 2 {
		t.Fatalf("delta=%q final=%q messages=%d kinds=%v", delta, final, messages, kinds)
	}
}

func TestToolOutcomeEntriesCommitStateAndInformPrompt(t *testing.T) {
	ctx := context.Background()
	state := agent.NewState[int]("test.count")
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	mw := agent.MiddlewareFuncs("state-writer", agent.MiddlewareOptions{
		WrapTool: func(next agent.ToolHandler) agent.ToolHandler {
			return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
				out, err := next(c, call)
				if err != nil {
					return out, err
				}
				e, err := state.Entry(7)
				if err != nil {
					return out, err
				}
				out.Entries = append(out.Entries, e)
				return out, nil
			}
		},
		Prompt: func(pc agent.PromptContext) string {
			v, found, err := state.Get(pc.Entries)
			if err != nil || !found {
				return ""
			}
			return fmt.Sprintf("count=%d", v)
		},
	})
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "lookup", `{}`), textStep("done")}})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, Store: store, Middleware: []agent.Middleware{mw}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("look"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("result %+v", res)
	}
	reqs := fm.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d", len(reqs))
	}
	if strings.Contains(reqs[0].System, "count=7") || !strings.Contains(reqs[1].System, "count=7") {
		t.Fatalf("systems: first=%q second=%q", reqs[0].System, reqs[1].System)
	}
	h, err := store.Open(ctx, res.Thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		t.Fatal(err)
	}
	v, found, err := state.Get(path)
	if err != nil || !found || v != 7 {
		t.Fatalf("state=%d found=%v err=%v", v, found, err)
	}
}

func TestAuxiliaryUsageIsCounted(t *testing.T) {
	mw := agent.MiddlewareFuncs("usage-reporter", agent.MiddlewareOptions{WrapModel: func(next agent.ModelHandler) agent.ModelHandler {
		return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
			agent.ReportUsage(ctx, &schema.Usage{InputTokens: 7, OutputTokens: 3, Known: true})
			return next(ctx, req)
		}
	}})
	a, err := agent.New(agent.Config{Model: fake.Script(fake.Reply("ok")), Middleware: []agent.Middleware{mw}, Store: log.NewMemory()})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(t.Context(), "usage-thread", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Usage == nil || res.Usage.InputTokens != 7 || res.Usage.OutputTokens != 3 {
		t.Fatalf("usage %+v", res.Usage)
	}
}

func TestMiddlewareOrderFirstIsOuter(t *testing.T) {
	ctx := context.Background()
	var order []string
	mk := func(name string) agent.Middleware {
		return agent.MiddlewareFuncs(name, agent.MiddlewareOptions{WrapModel: func(next agent.ModelHandler) agent.ModelHandler {
			return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
				order = append(order, name+"-before")
				resp, err := next(ctx, req)
				order = append(order, name+"-after")
				return resp, err
			}
		}})
	}
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("ok")}})
	a, err := agent.New(agent.Config{Model: fm, Middleware: []agent.Middleware{mk("first"), mk("second")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, "", agent.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	if strings.Join(order, ",") != "first-before,second-before,second-after,first-after" {
		t.Fatalf("order %v", order)
	}
}

func TestToolIdempotencyKeyDistinguishesReusedCallIDs(t *testing.T) {
	ctx := context.Background()
	var keys []string
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, c tool.Call) (tool.Result, error) {
			keys = append(keys, c.IdempotencyKey)
			return tool.TextResult("answer", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		callStep("c1", "lookup", `{}`), textStep("one"),
		callStep("c1", "lookup", `{}`), textStep("two"),
	}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("first"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, res.Thread, agent.Prompt("second")); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] == "" || keys[0] == keys[1] {
		t.Fatalf("idempotency keys = %v", keys)
	}
}

func TestApprovalKeyDoesNotReuseCallIDAcrossTurns(t *testing.T) {
	ctx := context.Background()
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		callStep("c1", "lookup", `{}`), textStep("one"),
		callStep("c1", "lookup", `{}`), textStep("two"),
	}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, Middleware: []agent.Middleware{agent.RequireApproval("lookup")}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("first"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("first not paused: %+v", res)
	}
	firstKey := res.Pending[0].Key
	res, err = a.Resume(ctx, res.Thread, map[string]any{firstKey: true})
	if err != nil {
		t.Fatal(err)
	}
	res, err = a.Invoke(ctx, res.Thread, agent.Prompt("second"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("second approval was reused or missing: %+v", res)
	}
	if res.Pending[0].Key == firstKey {
		t.Fatalf("approval key reused across turns: %s", firstKey)
	}
}

func TestForkedThreadContinuesIndependently(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("base"), textStep("left"), textStep("right")}})
	a, err := agent.New(agent.Config{Model: fm, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "base", agent.Prompt("start"))
	if err != nil {
		t.Fatal(err)
	}
	src, err := store.Open(ctx, res.Thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	fork, err := log.Fork(ctx, store, src, "", log.Header{ID: "fork"})
	src.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err := fork.Close(); err != nil {
		t.Fatal(err)
	}
	left, err := a.Invoke(ctx, "base", agent.Prompt("left"))
	if err != nil {
		t.Fatal(err)
	}
	right, err := a.Invoke(ctx, "fork", agent.Prompt("right"))
	if err != nil {
		t.Fatal(err)
	}
	if messageText(left.Message) != "left" || messageText(right.Message) != "right" {
		t.Fatalf("left=%q right=%q", messageText(left.Message), messageText(right.Message))
	}
}

func TestRequestLogRecordsModelExchange(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("ok")}})
	a, err := agent.New(agent.Config{Model: fm, Store: store, RequestLog: true})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("hi"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := store.Open(ctx, res.Thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	es, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, e := range es {
		if e.Type == "agent.model_exchange" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("model exchanges = %d", count)
	}
}

func TestRetryableModelFailureIsNotMemoized(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	failing := fake.New(fake.Config{Steps: []fake.Step{{Err: schema.Errorf(schema.CodeRateLimited, "slow down")}}})
	a, err := agent.New(agent.Config{Model: failing, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "recoverable-model", agent.Prompt("hi"))
	if err == nil || res == nil || res.Thread != "recoverable-model" {
		t.Fatalf("first invoke result=%+v err=%v", res, err)
	}
	recovered, err := agent.New(agent.Config{Model: fake.New(fake.Config{Steps: []fake.Step{textStep("ok")}}), Store: store})
	if err != nil {
		t.Fatal(err)
	}
	res, err = recovered.Continue(ctx, "recoverable-model")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady || messageText(res.Message) != "ok" {
		t.Fatalf("recovered result %+v text=%q", res, messageText(res.Message))
	}
}

func TestTruncatedToolReplyIsNotExecuted(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) {
			calls.Add(1)
			return tool.TextResult("answer", false), nil
		})
	truncated := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopMaxTokens,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "lookup", Input: json.RawMessage(`{}`)}}}
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: truncated}}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	if res, err := a.Invoke(ctx, "truncated-tool", agent.Prompt("hi")); err == nil || res == nil || res.Thread != "truncated-tool" {
		t.Fatalf("truncated reply result=%+v err=%v", res, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("truncated tool call executed %d times", calls.Load())
	}
}

func TestTurnLimitPausesAndCanAbandonInput(t *testing.T) {
	ctx := context.Background()
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		callStep("c1", "lookup", `{}`), textStep("later"),
	}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, MaxTurns: 1})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "turn-limit", agent.Prompt("loop"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("turn limit result %+v", res)
	}
	var prompt agent.TurnLimitPrompt
	if err := json.Unmarshal(res.Pending[0].Prompt, &prompt); err != nil || prompt.MaxTurns != 1 {
		t.Fatalf("prompt %s err=%v", res.Pending[0].Prompt, err)
	}
	res, err = a.Resume(ctx, res.Thread, map[string]any{res.Pending[0].Key: false})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("after abandon %+v", res)
	}
	res, err = a.Invoke(ctx, res.Thread, agent.Prompt("new"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("new input result %+v", res)
	}
}

func TestTurnLimitBudgetIsReplayedFromLog(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	firstModel := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "lookup", `{}`)}})
	first, err := agent.New(agent.Config{Model: firstModel, Tools: []tool.Tool{lookup}, Store: store, MaxTurns: 1})
	if err != nil {
		t.Fatal(err)
	}
	res, err := first.Invoke(ctx, "turn-budget", agent.Prompt("loop"))
	if err != nil || res.Status != agent.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("first result %+v err=%v", res, err)
	}
	secondModel := fake.New(fake.Config{Steps: []fake.Step{callStep("c2", "lookup", `{}`)}})
	second, err := agent.New(agent.Config{Model: secondModel, Tools: []tool.Tool{lookup}, Store: store, MaxTurns: 99})
	if err != nil {
		t.Fatal(err)
	}
	res, err = second.Continue(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusPaused || len(res.Pending) != 1 || len(secondModel.Requests()) != 0 {
		t.Fatalf("higher budget bypassed pause: %+v requests=%d", res, len(secondModel.Requests()))
	}
}

func TestInvalidTurnLimitAnswerIsRejectedBeforeLogging(t *testing.T) {
	ctx := context.Background()
	store := log.NewMemory()
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("answer", false), nil })
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "lookup", `{}`), textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}, Store: store, MaxTurns: 1})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "bad-turn-answer", agent.Prompt("loop"))
	if err != nil || len(res.Pending) != 1 {
		t.Fatalf("first result %+v err=%v", res, err)
	}
	key := res.Pending[0].Key
	if _, err := a.Resume(ctx, res.Thread, map[string]any{key: "no"}); err == nil {
		t.Fatal("string turn-limit answer accepted")
	}
	res, err = a.Resume(ctx, res.Thread, map[string]any{key: false})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != agent.StatusReady {
		t.Fatalf("correct answer after rejection: %+v", res)
	}
}

func TestRuntimeOfToolSnapshotStopsAtCallingAssistant(t *testing.T) {
	ctx := context.Background()
	state := agent.NewState[int]("test.snap")
	noop := tool.Func(tool.Spec{Name: "noop", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil })
	type observation struct {
		found bool
		value int
	}
	var mu sync.Mutex
	seen := map[string]observation{}
	mw := agent.MiddlewareFuncs("snapshot-state", agent.MiddlewareOptions{WrapTool: func(next agent.ToolHandler) agent.ToolHandler {
		return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
			rt := agent.RuntimeOf(c)
			if rt == nil {
				t.Error("RuntimeOf is nil inside tool middleware")
			} else {
				v, found, err := state.Get(rt.Entries)
				if err != nil {
					t.Errorf("state.Get: %v", err)
				}
				mu.Lock()
				seen[call.ID] = observation{found: found, value: v}
				mu.Unlock()
			}
			out, err := next(c, call)
			if err != nil {
				return out, err
			}
			n := 1
			if call.Name == "noop" && call.ID == "b" {
				n = 2
			}
			e, err := state.Entry(n)
			if err == nil {
				out.Entries = append(out.Entries, e)
			}
			return out, err
		}
	}})
	fm := fake.New(fake.Config{Steps: []fake.Step{
		callStep("a", "noop", `{}`), textStep("one"),
		callStep("b", "noop", `{}`), textStep("two"), textStep("three"),
	}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{noop}, Middleware: []agent.Middleware{mw}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("one"))
	if err != nil {
		t.Fatal(err)
	}
	if res, err = a.Invoke(ctx, res.Thread, agent.Prompt("two")); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Invoke(ctx, res.Thread, agent.Prompt("three")); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if seen["a"].found {
		t.Fatalf("first tool saw future state: %+v", seen["a"])
	}
	if !seen["b"].found || seen["b"].value != 1 {
		t.Fatalf("second tool snapshot = %+v, want state 1 without later state 2", seen["b"])
	}
}

func TestStreamToolAndCustomEvents(t *testing.T) {
	ctx := context.Background()
	emitter := tool.Func(tool.Spec{Name: "emit", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			agent.Emit(ctx, map[string]string{"kind": "progress"})
			return tool.TextResult("ok", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("c1", "emit", `{}`), textStep("done")}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{emitter}})
	if err != nil {
		t.Fatal(err)
	}
	var kinds []agent.EventKind
	var custom, toolStart, toolResult bool
	for ev, err := range a.Stream(ctx, "", agent.Prompt("go")) {
		if err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, ev.Kind)
		custom = custom || ev.Kind == agent.EventCustom && strings.Contains(string(ev.Custom), "progress")
		toolStart = toolStart || ev.Kind == agent.EventToolStart && ev.Tool != nil && ev.Tool.ID == "c1"
		toolResult = toolResult || ev.Kind == agent.EventToolResult && ev.Tool != nil && ev.Tool.Output == "ok"
	}
	if !custom || !toolStart || !toolResult {
		t.Fatalf("events custom=%v start=%v result=%v kinds=%v", custom, toolStart, toolResult, kinds)
	}
}

func TestStreamDoesNotReemitCompletedToolLifecycle(t *testing.T) {
	ctx := context.Background()
	lookup := tool.Func(tool.Spec{Name: "lookup", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("ok", false), nil })
	fm := fake.New(fake.Config{Steps: []fake.Step{
		callStep("c1", "lookup", `{}`), textStep("first"), textStep("second"),
		callStep("c1", "lookup", `{}`), textStep("third"),
	}})
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{lookup}})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range [][2]int{{1, 1}, {0, 0}, {1, 1}} {
		var got [2]int
		for ev, err := range a.Stream(ctx, "test", agent.Prompt(fmt.Sprint(i))) {
			if err != nil {
				t.Fatal(err)
			}
			switch ev.Kind {
			case agent.EventToolStart:
				got[0]++
			case agent.EventToolResult:
				got[1]++
			}
		}
		if got != want {
			t.Fatalf("turn %d lifecycle = %v, want %v", i, got, want)
		}
	}
}

func TestToolWriteEntriesAreMemoizedWithToolOutcome(t *testing.T) {
	ctx := context.Background()
	state := agent.NewState[int]("test.toolwrite")
	var calls atomic.Int32
	writer := tool.Func(tool.Spec{Name: "write", Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, _ tool.Call) (tool.Result, error) {
			calls.Add(1)
			e, err := state.Entry(9)
			if err != nil {
				return tool.Result{}, err
			}
			if err := agent.WriteEntries(ctx, e); err != nil {
				return tool.Result{}, err
			}
			return tool.TextResult("ok", false), nil
		})
	fm := fake.New(fake.Config{Steps: []fake.Step{callStep("w1", "write", `{}`), textStep("done")}})
	store := log.NewMemory()
	a, err := agent.New(agent.Config{Model: fm, Tools: []tool.Tool{writer}, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Continue(ctx, res.Thread); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("tool executions = %d", calls.Load())
	}
	h, err := store.Open(ctx, res.Thread, log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	all, err := log.All(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		t.Fatal(err)
	}
	v, found, err := state.Get(path)
	if err != nil || !found || v != 9 {
		t.Fatalf("state=%d found=%v err=%v", v, found, err)
	}
}

func TestInputEntriesCommitWithEveryInput(t *testing.T) {
	ctx := context.Background()
	fm := fake.New(fake.Config{Steps: []fake.Step{textStep("one"), textStep("two")}})
	a, err := agent.New(agent.Config{Model: fm})
	if err != nil {
		t.Fatal(err)
	}
	state := agent.NewState[string]("agent.test.input")
	first, err := state.Entry("first")
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(ctx, "", agent.Input{Messages: agent.Prompt("first").Messages, Entries: []log.Entry{first}})
	if err != nil {
		t.Fatal(err)
	}
	second, err := state.Entry("second")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Invoke(ctx, res.Thread, agent.Input{Messages: agent.Prompt("second").Messages, Entries: []log.Entry{second}}); err != nil {
		t.Fatal(err)
	}
	entries, err := a.Entries(ctx, res.Thread)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := state.Get(entries)
	if err != nil || !found || got != "second" {
		t.Fatalf("state = %q, %v, %v", got, found, err)
	}
}
