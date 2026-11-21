package fake_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

func ExampleScript() {
	m := fake.Script(
		fake.Call("weather", map[string]any{"city": "Oslo"}),
		fake.Reply("It is sunny in Oslo."),
	)
	st, _ := m.Stream(context.Background(), &model.Request{})
	msg, _ := model.Collect(st, nil)
	fmt.Println(msg.Content[0].ToolName, string(msg.Content[0].Input))

	st, _ = m.Stream(context.Background(), &model.Request{})
	msg, _ = model.Collect(st, nil)
	fmt.Println(msg.Content[0].Text)
	// Output:
	// weather {"city":"Oslo"}
	// It is sunny in Oslo.
}

func TestScriptHelpers(t *testing.T) {
	type query struct {
		Q string `json:"q"`
	}
	m := fake.Script(
		fake.CallID("c1", "search", query{Q: "go"}),
		fake.Calls(
			fake.ToolUse{Name: "a"},
			fake.ToolUse{ID: "c2", Name: "b", Args: `{"n":1}`},
		),
		fake.Thinking("hmm", "done"),
		fake.Error(schema.Errorf(schema.CodeProviderUnavailable, "boom")),
	)
	if !m.Capabilities().Tools || m.Capabilities().MaxContext == 0 {
		t.Fatalf("unexpected capabilities: %+v", m.Capabilities())
	}

	// 1. CallID with struct args
	st, err := m.Stream(context.Background(), &model.Request{})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := model.Collect(st, nil)
	if err != nil || len(msg.Content) != 1 || msg.Content[0].ToolCallID != "c1" || string(msg.Content[0].Input) != `{"q":"go"}` {
		t.Fatalf("step 1 = %+v err=%v", msg, err)
	}

	// 2. Parallel Calls with nil + JSON string args
	st, _ = m.Stream(context.Background(), &model.Request{})
	msg, err = model.Collect(st, nil)
	if err != nil || len(msg.Content) != 2 || msg.Content[0].ToolCallID == "" || string(msg.Content[0].Input) != `{}` || msg.Content[1].ToolCallID != "c2" {
		t.Fatalf("step 2 = %+v err=%v", msg, err)
	}

	// 3. Thinking + Reply
	st, _ = m.Stream(context.Background(), &model.Request{})
	msg, err = model.Collect(st, nil)
	if err != nil || len(msg.Content) != 2 || msg.Content[0].Thinking != "hmm" || msg.Content[1].Text != "done" {
		t.Fatalf("step 3 = %+v err=%v", msg, err)
	}

	// 4. Error
	st, _ = m.Stream(context.Background(), &model.Request{})
	if _, err = model.Collect(st, nil); err == nil {
		t.Fatal("step 4 expected error")
	}
}
