package agentkit_test

import (
	"context"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
	"github.com/threads3/threads3/tool"
)

// A tool-calling run stores the same conversation under every durability
// mode, readable by a new agent over the same checkpointer.
func TestAgentDurabilityModes(t *testing.T) {
	ctx := context.Background()
	weather := tool.Typed(tool.Spec{Name: "weather", Version: "1", Description: "Current weather", Effect: tool.EffectReadOnly},
		func(_ context.Context, _ tool.Call, in weatherIn) (tool.Result, error) {
			return tool.TextResult("sunny in "+in.City, false), nil
		})
	for _, d := range []kernel.Durability{kernel.DurabilitySync, kernel.DurabilityAsync, kernel.DurabilityExit} {
		t.Run(string(d), func(t *testing.T) {
			sv := checkpoint.NewMemory()
			a, err := agentkit.New(fake.Script(fake.Call("weather", weatherIn{City: "Oslo"}), fake.Reply("It is sunny in Oslo.")),
				agentkit.WithTools(weather), agentkit.WithCheckpointer(sv), agentkit.WithDurability(d))
			if err != nil {
				t.Fatal(err)
			}
			res, err := a.Invoke(ctx, "t", agentkit.Prompt("Weather in Oslo?"))
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Messages) != 4 {
				t.Fatalf("messages: %d", len(res.Messages))
			}
			reader, _ := agentkit.New(fake.Script(), agentkit.WithCheckpointer(sv))
			st, err := reader.State(ctx, "t")
			if err != nil {
				t.Fatal(err)
			}
			if got := agentkit.Messages.Get(st.State); len(got) != 4 || agentkit.TextOf(got[3]) != "It is sunny in Oslo." {
				t.Fatalf("stored conversation: %+v", got)
			}
		})
	}
}
