package runtime_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

// Config.BindDefinition rewrites each run's definition for its principal
// before it is persisted (sub-agents and continuations included).
func TestBindDefinitionPerPrincipal(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("a")}, {Message: textMsg("b")}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm}, Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(),
		BindDefinition: func(_, principal string, def agent.Definition) agent.Definition {
			def.Instructions = strings.ReplaceAll(def.Instructions, "{{$user.id}}", principal)
			return def
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	def := autoDef()
	def.Instructions = "you serve {{$user.id}}"
	ctx := context.Background()
	r1, _ := e.Submit(ctx, runtime.SubmitRequest{Definition: def, Principal: "user:alice", Input: runtime.TextInput("hi")})
	rec := mustTerminal(t, e, r1.RunID, store.RunSucceeded)
	if rec.Definition.Instructions != "you serve user:alice" || rec.DefinitionDigest != rec.Definition.Digest() {
		t.Fatalf("bound: %q", rec.Definition.Instructions)
	}
	// a continuation without an explicit principal binds to the inherited one
	r2, _ := e.Submit(ctx, runtime.SubmitRequest{TaskID: r1.TaskID, Definition: def, Input: runtime.TextInput("again")})
	if rec := mustTerminal(t, e, r2.RunID, store.RunSucceeded); rec.Definition.Instructions != "you serve user:alice" {
		t.Fatalf("continuation: %q", rec.Definition.Instructions)
	}
}
