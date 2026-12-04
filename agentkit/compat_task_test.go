package agentkit

import (
	"context"
	"testing"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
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
	res, err := durable.Run(context.Background(), st, "t", func(c durable.Ctx) (struct{}, error) {
		return struct{}{}, a.compatLoop(c, "t", first, kernel.Thread("t"))
	})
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
