package runtime_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Cancel re-queues a running run for its next boundary. Whoever claims it
// next — this engine's scheduler before the old worker noticed, or another
// engine — finalizes it cancelled: its pending tool call never runs again.
func TestCancelledRunIsNotRunAgainWhenReclaimed(t *testing.T) {
	var starts atomic.Int32
	started := make(chan struct{}, 4)
	block := funcTool("block", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		starts.Add(1)
		started <- struct{}{}
		<-ctx.Done()
		time.Sleep(50 * time.Millisecond) // the scheduler claims the re-queued run meanwhile
		return tool.Result{}, ctx.Err()
	})
	e := newEngine(t, testStore(t), fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "block", []byte(`{}`))}}}), regWith(t, block))
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("block"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	if err := e.Cancel(context.Background(), ref.RunID); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunCancelled)
	time.Sleep(200 * time.Millisecond)
	if n := starts.Load(); n != 1 {
		t.Fatalf("the cancelled run's tool ran %d times", n)
	}
}
