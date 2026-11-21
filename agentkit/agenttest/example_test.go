package agenttest_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/agenttest"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func ExampleAssertToolCalled() {
	type weatherIn struct {
		City string `json:"city"`
	}
	weather, calls := agenttest.CountTool(tool.ReadOnly("weather", "Weather",
		func(_ context.Context, in weatherIn) (string, error) {
			return "sunny in " + in.City, nil
		}))
	m := fake.Script(
		fake.Call("weather", weatherIn{City: "Oslo"}),
		fake.Reply("It is sunny in Oslo."),
	)
	a, _ := agentkit.New(m, agentkit.WithTools(weather))
	res, _ := a.Chat(context.Background(), "", "Weather in Oslo?")

	t := &testing.T{}
	agenttest.AssertToolCalled(t, res, "weather", map[string]any{"city": "Oslo"})
	agenttest.AssertText(t, res, "Oslo")
	fmt.Println(!t.Failed(), calls.Load())
	// Output:
	// true 1
}
