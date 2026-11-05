package runtime_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

// Design 22 F6: consolidation reviews the agent's finished sessions once.
func TestConsolidateMemory(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: textMsg("sure, Friday works")},
		{Message: textMsg("saved 1 memory")},
	}})
	e := newEngine(t, testStore(t), fm, regWith(t))
	ctx := context.Background()
	def := autoDef()
	r1, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("let's meet on Friday")})
	mustTerminal(t, e, r1.RunID, store.RunSucceeded)
	ref, mark, err := e.ConsolidateMemory(ctx, runtime.ConsolidatorDefinition(def.Name, "fake"), def.Name, time.Time{})
	if err != nil || ref.RunID == "" || mark.IsZero() {
		t.Fatalf("consolidate: %+v %v %v", ref, mark, err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(ctx, ref.RunID)
	if in := v.Messages[0].Message.Content; !strings.Contains(in[len(in)-1].Text, "let's meet on Friday") {
		t.Fatalf("input: %+v", in)
	}
	// nothing new after the watermark (the consolidation run itself is skipped)
	ref2, mark2, err := e.ConsolidateMemory(ctx, runtime.ConsolidatorDefinition(def.Name, "fake"), def.Name, mark)
	if err != nil || ref2.RunID != "" || !mark2.Equal(mark) {
		t.Fatalf("second: %+v %v %v", ref2, mark2, err)
	}
}
