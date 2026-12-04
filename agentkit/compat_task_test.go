package agentkit

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

func TestLegacyTaskKeyedInterruptResumesByKey(t *testing.T) {
	st := log.NewMemory()
	answerCh := kernel.NewChannel[string]("answer")
	calls := 0
	node := func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
		calls++
		answer, err := kernel.InterruptForAs[string](ctx, "question", map[string]string{"question": "continue?"})
		if err != nil {
			return nil, err
		}
		return kernel.Update(answerCh.Set(answer)), nil
	}
	var final legacyTaskOutcome
	fn := func(c durable.Ctx) (bool, error) {
		out, err := runLegacyTask(c, "legacy-test", "legacy/test/", kernel.TaskEnv{Info: kernel.TaskInfo{ThreadID: "t", TaskID: "task", Node: "hook"}}, node, kernel.State{})
		final = out
		return err == nil, err
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first run: %+v %v", res, err)
	}
	if len(res.Pending) != 1 || res.Pending[0].Key != "legacy/test/question" {
		t.Fatalf("pending: %+v", res.Pending)
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"legacy/test/question": "yes"}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("resumed: %+v %v", res, err)
	}
	state, err := kernel.State{}.Apply([]kernel.ChannelDef{answerCh}, final.Update...)
	if err != nil {
		t.Fatal(err)
	}
	if got := answerCh.Get(state); got != "yes" {
		t.Fatalf("answer = %q", got)
	}
	if calls != 2 {
		t.Fatalf("node calls = %d, want 2", calls)
	}
	res, err = durable.Run(ctx, st, "t", fn)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("replay: %+v %v", res, err)
	}
	if calls != 2 {
		t.Fatalf("node calls after replay = %d, want 2", calls)
	}
}

func TestCompatLoopRunsSimpleModelTurn(t *testing.T) {
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn,
		Content: []schema.Block{{Type: schema.BlockText, Text: "hello"}}}}}})
	a, err := New(m)
	if err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	first := toWire([]kernel.Write{Messages.Set([]schema.Message{UserText("hi")})})
	fn := func(c durable.Ctx) (struct{}, error) {
		return struct{}{}, a.compatLoop(c, "t", kernel.Thread("t"), nil)
	}
	res, err := durable.Run(context.Background(), st, "t", fn)
	if err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(context.Background(), st, "t", map[string]any{"agentkit/input/0": first}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(context.Background(), st, "t", fn)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != durable.StatusPaused || len(res.Pending) != 1 || res.Pending[0].Key != "agentkit/input/1" {
		t.Fatalf("result: %+v", res)
	}
	h, err := st.Open(context.Background(), "t", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	es, err := h.Read(context.Background(), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	view, err := log.BuildView(es)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Messages) != 2 || TextOf(view.Messages[1]) != "hello" {
		t.Fatalf("messages: %+v", view.Messages)
	}
	if len(m.Requests()) != 1 {
		t.Fatalf("model requests = %d", len(m.Requests()))
	}
}

func TestCompatLoopRunsToolTurn(t *testing.T) {
	runs := 0
	weather := tool.Typed(tool.Spec{Name: "weather", Effect: tool.EffectReadOnly}, func(_ context.Context, _ tool.Call, in struct {
		City string `json:"city"`
	}) (tool.Result, error) {
		runs++
		return tool.TextResult("sunny in "+in.City, false), nil
	})
	call := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "weather", Input: json.RawMessage(`{"city":"Oslo"}`)}}}
	done := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: call}, {Message: done}}})
	a, err := New(m, WithTools(weather))
	if err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	first := toWire([]kernel.Write{Messages.Set([]schema.Message{UserText("hi")})})
	fn := func(c durable.Ctx) (struct{}, error) {
		return struct{}{}, a.compatLoop(c, "t", kernel.Thread("t"), nil)
	}
	res, err := durable.Run(context.Background(), st, "t", fn)
	if err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(context.Background(), st, "t", map[string]any{"agentkit/input/0": first}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(context.Background(), st, "t", fn)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != durable.StatusPaused {
		t.Fatalf("result: %+v", res)
	}
	if runs != 1 {
		t.Fatalf("runs = %d", runs)
	}
	h, err := st.Open(context.Background(), "t", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	es, err := h.Read(context.Background(), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	view, err := log.BuildView(es)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Messages) != 4 || TextOf(view.Messages[3]) != "done" {
		t.Fatalf("messages: %+v", view.Messages)
	}
}

func TestCompatLoopHumanInTheLoopRunsToolOnce(t *testing.T) {
	runs := 0
	send := tool.Typed(tool.Spec{Name: "send", Effect: tool.EffectExternalWrite}, func(_ context.Context, _ tool.Call, _ struct{}) (tool.Result, error) {
		runs++
		return tool.TextResult("sent", false), nil
	})
	call := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopToolUse, Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "send", Input: json.RawMessage(`{}`)}}}
	done := &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: "done"}}}
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: call}, {Message: done}}})
	a, err := New(m, WithTools(send), WithMiddleware(HumanInTheLoop(map[string]InterruptConfig{"send": {}})))
	if err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	first := toWire([]kernel.Write{Messages.Set([]schema.Message{UserText("hi")})})
	fn := func(c durable.Ctx) (struct{}, error) {
		return struct{}{}, a.compatLoop(c, "t", kernel.Thread("t"), nil)
	}
	ctx := context.Background()
	res, err := durable.Run(ctx, st, "t", fn)
	if err != nil {
		t.Fatal(err)
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{"agentkit/input/0": first}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(ctx, st, "t", fn)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != durable.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("first result: %+v", res)
	}
	key := res.Pending[0].Key
	if !strings.Contains(key, "#hitl:c1") {
		t.Fatalf("approval key %q", key)
	}
	if runs != 0 {
		t.Fatalf("tool ran before approval")
	}
	if err := durable.Resume(ctx, st, "t", map[string]any{key: Decision{Type: Approve}}); err != nil {
		t.Fatal(err)
	}
	res, err = durable.Run(ctx, st, "t", fn)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != durable.StatusPaused || len(res.Pending) != 1 || res.Pending[0].Key != "agentkit/input/1" {
		t.Fatalf("resumed result: %+v", res)
	}
	if runs != 1 {
		t.Fatalf("runs = %d, want 1", runs)
	}
}
