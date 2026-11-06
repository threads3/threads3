package runtime_test

import (
	"context"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

func refusalMsg() *schema.Message {
	return &schema.Message{ID: "mref", Role: schema.RoleAssistant, StopReason: schema.StopRefusal,
		Content: []schema.Block{{Type: schema.BlockText, Text: "I can't help with that."}}}
}

// A refusal (stop_reason refusal) tries the fallback models first; when all
// refuse, OnRefusal "" keeps the refusal as the answer and "fail" fails the
// run with model_refused.
func TestRefusalFallsBackOrFails(t *testing.T) {
	refuser := func() *fake.Model {
		return fake.New(fake.Config{Info: model.Info{Provider: "p", Model: "refuser"}, Steps: []fake.Step{{Message: refusalMsg()}}})
	}
	// refusal → fallback answers
	e := newEngine(t, testStore(t), refuser(), regWith(t))
	e.SetModel("good", fake.New(fake.Config{Info: model.Info{Provider: "p", Model: "good"}, Steps: []fake.Step{{Message: textMsg("answer")}}}))
	def := autoDef()
	def.Model = ""
	def.FallbackModels = []string{"good"}
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	if v := mustTerminal(t, e, ref.RunID, store.RunSucceeded); v.Result != "answer" {
		t.Fatalf("fallback result %q", v.Result)
	}
	// no fallback, default: the refusal stays the answer
	e2 := newEngine(t, testStore(t), refuser(), regWith(t))
	def2 := autoDef()
	def2.Model = ""
	ref, _ = e2.Submit(context.Background(), runtime.SubmitRequest{Definition: def2, Input: runtime.TextInput("hi")})
	if v := mustTerminal(t, e2, ref.RunID, store.RunSucceeded); v.Result != "I can't help with that." {
		t.Fatalf("kept result %q", v.Result)
	}
	// OnRefusal fail
	e3 := newEngine(t, testStore(t), refuser(), regWith(t))
	def3 := autoDef()
	def3.Model = ""
	def3.OnRefusal = "fail"
	ref, _ = e3.Submit(context.Background(), runtime.SubmitRequest{Definition: def3, Input: runtime.TextInput("hi")})
	v := mustTerminal(t, e3, ref.RunID, store.RunFailed)
	if v.Error == nil || v.Error.Code != schema.CodeModelRefused {
		t.Fatalf("error %+v", v.Error)
	}
	def3.OnRefusal = "bogus"
	if _, err := e3.Submit(context.Background(), runtime.SubmitRequest{Definition: def3, Input: runtime.TextInput("hi")}); schema.CodeOf(err) != schema.CodeInvalidInput {
		t.Fatalf("bogus on_refusal: %v", err)
	}
}
