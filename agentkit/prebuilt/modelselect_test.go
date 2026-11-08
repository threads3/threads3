package prebuilt_test

import (
	"context"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/schema"
)

type tier struct{ premium bool }

func TestModelSelect(t *testing.T) {
	reply := func(s string) fake.Step {
		return fake.Step{Message: &schema.Message{Role: schema.RoleAssistant, StopReason: schema.StopEndTurn, Content: []schema.Block{{Type: schema.BlockText, Text: s}}}}
	}
	basic, premium := fake.New(fake.Config{Steps: []fake.Step{reply("basic")}}), fake.New(fake.Config{Steps: []fake.Step{reply("premium")}})
	sel := prebuilt.ModelSelect(func(ctx context.Context, _ *agentkit.ModelRequest) model.Model {
		if t, _ := agentkit.ContextAs[tier](ctx); t.premium {
			return premium
		}
		return nil
	})
	a, _ := agentkit.New(basic, agentkit.WithMiddleware(sel))
	res, err := a.Invoke(context.Background(), "", agentkit.Prompt("hi"), agentkit.WithContext(tier{premium: true}))
	if err != nil || res.Text() != "premium" {
		t.Fatalf("%v %q", err, res.Text())
	}
}
