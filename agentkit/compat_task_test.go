package agentkit

import (
	"context"
	"testing"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/log"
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
		out, err := runLegacyTask(c, "legacy-test", "legacy/test", kernel.TaskEnv{Info: kernel.TaskInfo{ThreadID: "t", TaskID: "task", Node: "hook"}}, node, kernel.State{})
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
