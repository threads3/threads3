package trace_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/integrations/store/sqlite"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/trace"
)

// A retried graph node carries its retries on its span (design 22 F1).
func TestGraphRetriesOnSpan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var n atomic.Int32
	flaky := func(context.Context, map[string]json.RawMessage) (json.RawMessage, error) {
		if n.Add(1) == 1 {
			return nil, errors.New("transient")
		}
		return json.RawMessage(`"ok"`), nil
	}
	g := graph.New("g", "1").State("input", "").State("out", "").Compute("n", "flaky", "out").StartFrom("n").OutputKey("out").Build()
	node := g.Nodes["n"]
	node.Retry = &graph.RetryPolicy{MaxAttempts: 2, BackoffMS: 1}
	g.Nodes["n"] = node
	e, err := runtime.New(ctx, runtime.Config{Store: st, Models: map[string]model.Model{"fake": fake.New(fake.Config{})}, DefaultModel: "fake",
		Tools: tool.NewRegistry(), Workdir: t.TempDir(), Graphs: map[string]graph.Graph{"g": g}, Funcs: map[string]graph.Func{"flaky": flaky}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(ctx, runtime.SubmitRequest{Definition: agent.Definition{Name: "a", Model: "fake", Graph: "g", Policy: policy.Config{Mode: policy.ModeFullAuto}}, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.WaitTerminal(ctx, ref.RunID); err != nil {
		t.Fatal(err)
	}
	tr, err := (&trace.Service{Engine: e}).Build(ctx, ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	for _, sp := range tr.Spans {
		if sp.Kind == "graph" {
			if r, _ := sp.Detail["retries"].([]map[string]any); len(r) != 1 {
				t.Fatalf("retries: %+v", sp.Detail)
			}
			return
		}
	}
	t.Fatalf("no graph span: %+v", tr.Spans)
}
