package runtime_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// With AgentkitLoop a tool-calling run ends the same way, and its messages
// and events land in the domain tables.
func TestAgentkitLoopRunsAndProjects(t *testing.T) {
	ran := 0
	reg := regWith(t, funcTool("look", tool.EffectReadOnly, func(context.Context, tool.Call) (tool.Result, error) {
		ran++
		return tool.TextResult("seen", false), nil
	}))
	m := fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "look", json.RawMessage(`{}`))}, {Message: textMsg("done")}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake", AgentkitLoop: true,
		Models: map[string]model.Model{"fake": m}, Tools: reg, Workdir: t.TempDir(), Retry: fastRetry()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("look"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if rec.Result != "done" || ran != 1 || len(viewMessages(v)) != 4 || rec.Turn != 2 {
		t.Fatalf("result=%q ran=%d messages=%d turn=%d", rec.Result, ran, len(viewMessages(v)), rec.Turn)
	}
	assertProtocolValid(t, viewMessages(v))
}
