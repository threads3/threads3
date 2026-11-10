package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

// TestLongRunScaling (THREADS3_BENCH=1): per-turn cost of one run of n
// tool-call turns. It should not grow with n.
func TestLongRunScaling(t *testing.T) {
	if os.Getenv("THREADS3_BENCH") == "" {
		t.Skip("set THREADS3_BENCH=1")
	}
	for _, n := range []int{25, 100, 200} {
		var steps []fake.Step
		for j := 0; j < n; j++ {
			steps = append(steps, fake.Step{Message: toolMsg(fmt.Sprintf("c%d", j), "echo", json.RawMessage(`{"text":"x"}`))})
		}
		steps = append(steps, fake.Step{Message: textMsg("done")})
		e := newEngine(t, testStore(t), fake.New(fake.Config{Steps: steps}), regWith(t, echoTool()))
		def := autoDef("echo")
		def.Budget = agent.Budget{MaxTurns: n + 5}
		start := time.Now()
		ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		v, err := e.WaitTerminal(ctx, ref.RunID)
		cancel()
		if err != nil || v.Record.Status != store.RunSucceeded {
			t.Fatalf("%v %s", err, v.Record.Status)
		}
		d := time.Since(start)
		t.Logf("turns=%d total=%v per-turn=%v", n, d.Round(time.Millisecond), (d / time.Duration(n)).Round(10*time.Microsecond))
	}
}
