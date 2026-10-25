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
	"github.com/threads3/framework/tool"
)

// The nudges reach the outgoing request but never the store: repeat a
// tool result and assert the second occurrence carries the note while
// the persisted message is untouched. Same for the budget reminder.
func TestStallNudgesInRequest(t *testing.T) {
	long := strings.Repeat("identical-output ", 10)
	m := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("a", "read_file", json.RawMessage(`{}`))},
		{Message: toolMsg("b", "read_file", json.RawMessage(`{}`))},
		{Message: textMsg("done")},
	}})
	// read_file returns the same long text twice
	readT := funcTool("read_file", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult(long, false), nil
	})
	e := newEngine(t, testStore(t), m, regWith(t, readT))
	def := autoDef("read_file")
	def.Budget.MaxTurns = 4
	ref, err := e.Submit(waitCtx(t), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	reqs := m.Requests()
	if len(reqs) < 2 {
		t.Fatalf("requests: %d", len(reqs))
	}
	// the request containing the second (repeated) result carries the note
	found := false
	for _, r := range reqs {
		for _, ms := range r.Messages {
			for _, b := range ms.Content {
				if b.Type == schema.BlockToolResult && len(b.Content) > 1 {
					if strings.Contains(b.Content[len(b.Content)-1].Text, "identical to an earlier tool result") {
						found = true
					}
				}
			}
		}
	}
	if !found {
		t.Fatal("repeat note missing from request")
	}
	// budget nudge on the last message of a late turn (turn 3 of 4: remaining 1)
	last := reqs[len(reqs)-1].Messages
	tail := last[len(last)-1].Content
	if !strings.Contains(tail[len(tail)-1].Text, "Turn budget") {
		t.Fatalf("budget nudge missing: %+v", tail)
	}
	// stored records untouched
	v, _ := e.Get(waitCtx(t), ref.RunID)
	for _, mr := range v.Messages {
		for _, b := range mr.Message.Content {
			if b.Type == schema.BlockToolResult {
				for _, c := range b.Content {
					if strings.Contains(c.Text, "[threads3]") {
						t.Fatal("nudge persisted to store")
					}
				}
			}
		}
	}
}
