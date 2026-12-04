package agentkit_test

import (
	"context"
	"errors"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/tool"
)

type research struct {
	Topic   string   `json:"topic"`
	Sources []string `json:"sources" reduce:"append"`
	Visits  int      `json:"visits" reduce:"sum"`
}

func TestStateSchema(t *testing.T) {
	sc := agentkit.MustStateSchema[research]()
	visit := tool.Func(tool.Spec{Name: "visit", Version: "1", Effect: tool.EffectReadOnly, Description: "visit"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			agentkit.ToolWrites(ctx, sc.Set(research{Sources: []string{"https://a.example"}, Visits: 1})...)
			return tool.TextResult("ok", false), nil
		})
	topic := agentkit.BeforeAgent("topic", func(_ context.Context, c *agentkit.Context) error {
		c.Write(sc.Set(research{Topic: "llm agents"})...)
		return nil
	})
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"v1", "visit", `{}`}, [3]string{"v2", "visit", `{}`}), text("done")}})
	a, err := agentkit.New(m, agentkit.WithTools(visit), agentkit.WithMiddleware(sc, topic))
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Invoke(context.Background(), "", agentkit.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	got := sc.Get(res.State)
	if got.Topic != "llm agents" || len(got.Sources) != 2 || got.Visits != 2 {
		t.Fatalf("state %+v", got)
	}
}

func TestParallelTasksKeepSingleWriterRule(t *testing.T) {
	sc := agentkit.MustStateSchema[research]()
	visit := tool.Func(tool.Spec{Name: "topic_write", Version: "1", Effect: tool.EffectReadOnly, Description: "write topic"},
		func(ctx context.Context, c tool.Call) (tool.Result, error) {
			agentkit.ToolWrites(ctx, sc.Set(research{Topic: "collision"})...)
			return tool.TextResult("ok", false), nil
		})
	m := fake.New(fake.Config{Steps: []fake.Step{calls([3]string{"v1", "topic_write", `{}`}, [3]string{"v2", "topic_write", `{}`}), text("done")}})
	a, err := agentkit.New(m, agentkit.WithTools(visit), agentkit.WithMiddleware(sc))
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.Invoke(context.Background(), "", agentkit.Prompt("go"))
	if !errors.Is(err, kernel.ErrInvalidUpdate) {
		t.Fatalf("err %v, want ErrInvalidUpdate", err)
	}
}
