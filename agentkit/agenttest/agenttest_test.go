package agenttest_test

import (
	"context"
	"errors"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/agenttest"
	"github.com/threads3/threads3/agentkit/trajectory"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

func TestAssertionsAndSpies(t *testing.T) {
	type weatherIn struct {
		City string `json:"city"`
	}
	base := tool.Typed(tool.Spec{Name: "weather", Version: "1", Description: "weather", Effect: tool.EffectReadOnly},
		func(_ context.Context, _ tool.Call, in weatherIn) (tool.Result, error) {
			return tool.TextResult("sunny in "+in.City, false), nil
		})
	weather, calls := agenttest.CountTool(base)
	deploy, deployCalls := agenttest.CountTool(tool.Func(
		tool.Spec{Name: "deploy", Version: "1", Effect: tool.EffectExternalWrite},
		func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("shipped", false), nil },
	))

	m := fake.Script(
		fake.Calls(
			fake.ToolUse{ID: "c1", Name: "weather", Args: map[string]any{"city": "Oslo"}},
			fake.ToolUse{ID: "c2", Name: "deploy", Args: map[string]any{"env": "prod"}},
		),
		fake.Reply("Deployed after checking Oslo weather."),
	)
	a, err := agentkit.New(m,
		agentkit.WithTools(weather, deploy),
		agentkit.WithMiddleware(agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"deploy": {}})),
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	res, err := a.Invoke(ctx, "t1", agentkit.Prompt("ship it"))
	if err != nil {
		t.Fatal(err)
	}
	agenttest.AssertInterrupted(t, res, "deploy")
	if calls.Load() != 1 || deployCalls.Load() != 0 {
		t.Fatalf("before approve: weather=%d deploy=%d", calls.Load(), deployCalls.Load())
	}

	res, err = a.Invoke(ctx, "t1", agentkit.ApproveAll(res))
	if err != nil {
		t.Fatal(err)
	}
	agenttest.AssertNotInterrupted(t, res)
	agenttest.AssertText(t, res, "Deployed")
	agenttest.AssertToolCalled(t, res, "weather", map[string]any{"city": "Oslo"})
	agenttest.AssertToolNotCalled(t, res, "delete_db")
	agenttest.AssertTrajectory(t, res, trajectory.Strict,
		trajectory.Call{Name: "weather"},
		trajectory.Call{Name: "deploy"},
	)
	// weather finished before the pause and must not run a second time
	if calls.Load() != 1 || deployCalls.Load() != 1 {
		t.Fatalf("after approve: weather=%d deploy=%d", calls.Load(), deployCalls.Load())
	}
}

func TestAssertOutputAndFailOnceTool(t *testing.T) {
	type forecast struct {
		City string `json:"city"`
	}
	flaky, attempts := agenttest.FailOnceTool(
		tool.Func(tool.Spec{Name: "ping", Version: "1", Effect: tool.EffectReadOnly},
			func(context.Context, tool.Call) (tool.Result, error) { return tool.TextResult("pong", false), nil }),
		errors.New("transient"),
	)
	if _, err := flaky.Execute(context.Background(), tool.Call{}); err == nil {
		t.Fatal("expected first call to fail")
	}
	if res, err := flaky.Execute(context.Background(), tool.Call{}); err != nil || res.Content[0].Text != "pong" || attempts.Load() != 2 {
		t.Fatalf("second call = %+v err=%v attempts=%d", res, err, attempts.Load())
	}

	m := fake.Script(fake.Call("respond", forecast{City: "Tokyo"}))
	a, err := agentkit.New(m, agentkit.WithOutput[forecast]())
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(context.Background(), "", agentkit.Prompt("forecast"))
	if err != nil {
		t.Fatal(err)
	}
	got := agenttest.AssertOutput[forecast](t, res)
	if got.City != "Tokyo" {
		t.Fatalf("got %+v", got)
	}
}
