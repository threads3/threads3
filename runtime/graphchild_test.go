package runtime_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

// An agent node whose sub-agent asks the user parks the graph run
// waiting/child; the graph's view lists the question, answering it there
// resumes the child and then the graph.
func TestGraphAgentNodeAskUser(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("q1", "ask_user", json.RawMessage(`{"question":"Which plan?","options":["A","B"]}`))},
		{Message: textMsg("plan B it is")},
	}})
	g := graph.New("ask", "1").State("input", "").State("report", "").
		Agent("work", "general", "plan {{input}}", "report").
		StartFrom("work").OutputKey("report").Build()
	e := graphEngine(t, testStore(t), fm, regWith(t), map[string]graph.Graph{"ask": g}, nil, nil)
	ref := submitGraph(t, e, graphDef("ask", "ask_user"), "upgrade")

	var v runtime.RunView
	waitFor(t, "graph parks on the question", func() bool {
		v, _ = e.Get(context.Background(), ref.RunID)
		return v.Record.Status == store.RunWaiting && v.Record.WaitReason == store.WaitChild && len(v.Pending) == 1
	})
	p := v.Pending[0]
	if p.Name != "ask_user" || p.CallID != "q1" || p.RunID == ref.RunID {
		t.Fatalf("pending = %+v", p)
	}
	if err := e.Decide(context.Background(), runtime.Decision{CallID: p.CallID, Approve: true,
		Input: json.RawMessage(`{"question":"Which plan?","options":["A","B"],"answer":"B"}`)}); err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ = e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "plan B it is" || len(v.Children) != 1 {
		t.Fatalf("result = %q, children = %v", v.Record.Result, v.Children)
	}
}

// The definition's sampling settings reach every model request.
func TestDefinitionSampling(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("ok")}}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	def := autoDef()
	temp, topP := 0.4, 0.7
	def.Temperature, def.TopP, def.Stop = &temp, &topP, []string{"END"}
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	r := fm.Requests()[0]
	if r.Temperature == nil || *r.Temperature != 0.4 || r.TopP == nil || *r.TopP != 0.7 || len(r.Stop) != 1 {
		t.Fatalf("request: %+v %+v %v", r.Temperature, r.TopP, r.Stop)
	}
}
