package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// A moderated exchange is a finished run of the task that never calls a
// model, emits the usual lifecycle events, and keeps the conversation
// intact for the next real run.
func TestAppendExchangeContinuesTask(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("first answer")},
		{Message: textMsg("third answer")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	ctx := context.Background()
	r1, err := e.Submit(ctx, runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("first question")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, r1.RunID, store.RunSucceeded)

	ref, err := e.AppendExchange(ctx, "local", r1.TaskID, "mod", xtxt("blocked question"), xtxt("preset reply"))
	if err != nil {
		t.Fatal(err)
	}
	if len(fm.Requests()) != 1 {
		t.Fatalf("exchange called the model: %d requests", len(fm.Requests()))
	}
	rec := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if rec.Result != "preset reply" || string(rec.Definition.Extensions["moderated"]) != "true" {
		t.Fatalf("record: %+v", rec)
	}
	evs, err := e.ReadEvents(ctx, ref.RunID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var created, finished bool
	for _, ev := range evs {
		created = created || ev.Type == schema.EventRunCreated
		finished = finished || ev.Type == schema.EventRunFinished
	}
	if !created || !finished {
		t.Fatalf("lifecycle events created=%v finished=%v", created, finished)
	}

	// the next real run sees the whole conversation, exchange included
	r3, err := e.Submit(ctx, runtime.SubmitRequest{TaskID: r1.TaskID, Definition: autoDef(), Input: runtime.TextInput("third question")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, r3.RunID, store.RunSucceeded)
	reqs := fm.Requests()
	b, _ := json.Marshal(reqs[len(reqs)-1].Messages)
	for _, want := range []string{"first question", "first answer", "blocked question", "preset reply", "third question"} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("history lost %q: %s", want, b)
		}
	}
}

func TestAppendExchangeNewTaskAndBusy(t *testing.T) {
	e := newEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t))
	ctx := context.Background()
	ref, err := e.AppendExchange(ctx, "local", "", "mod", xtxt("q"), xtxt("no"))
	if err != nil || ref.TaskID == "" {
		t.Fatalf("new task: %+v %v", ref, err)
	}
	if _, err := e.AppendExchange(ctx, "local", ref.TaskID, "mod", nil, xtxt("no")); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("empty user content: %v", err)
	}
}

func xtxt(s string) []schema.Block { return []schema.Block{{Type: schema.BlockText, Text: s}} }
