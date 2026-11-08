package agentkit_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/kernel/kvstore"
	"github.com/threads3/framework/tool"
)

func TestSteerFoldsInputBeforeNextModelCall(t *testing.T) {
	for name, q := range map[string]agentkit.SteerQueue{"memory": agentkit.NewMemorySteerQueue(), "store": agentkit.NewStoreSteerQueue(kvstore.NewMemory(nil))} {
		t.Run(name, func(t *testing.T) {
			var a *agentkit.Agent
			look := tool.Func(tool.Spec{Name: "look", Version: "1", Effect: tool.EffectReadOnly, Description: "look"},
				func(ctx context.Context, _ tool.Call) (tool.Result, error) {
					// the user steers while the tool runs
					return tool.TextResult("seen", false), a.Steer(ctx, "t", agentkit.UserText("also check B"))
				})
			m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"c", "look", `{}`}), text("done with B")}})
			a, _ = agentkit.New(m, agentkit.WithTools(look), agentkit.WithSteering(q))
			res, err := a.Invoke(ctx, "t", agentkit.Prompt("check A"))
			if err != nil || res.Text() != "done with B" {
				t.Fatalf("%q %v", res.Text(), err)
			}
			raw, _ := json.Marshal(m.Requests()[1].Messages)
			if strings.Count(string(raw), "also check B") != 1 {
				t.Fatalf("second request: %s", raw)
			}
			n := 0
			for _, msg := range res.Messages {
				if strings.Contains(agentkit.TextOf(msg), "also check B") {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("steer stored %d times", n)
			}
			if left, _ := q.Pending(ctx, "t"); len(left) > 1 {
				t.Fatalf("queue keeps %d", len(left))
			}
		})
	}
	if err := (func() error { a, _ := agentkit.New(fake.New(fake.Config{})); return a.Steer(ctx, "t") })(); err != agentkit.ErrNoSteering {
		t.Fatalf("err = %v", err)
	}
}
