package runtime_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

// With CheckpointKey the engine's runs work as before (tool call, result,
// final answer through the agent thread), and a bad key is refused at New.
func TestCheckpointKey(t *testing.T) {
	fm := fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "echo", []byte(`{"text":"secret"}`))}, {Message: textMsg("done")}}})
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), DefaultModel: "fake",
		Models: map[string]model.Model{"fake": fm}, Tools: regWith(t, echoTool()), Workdir: t.TempDir(), Retry: fastRetry(),
		CheckpointKey: bytes.Repeat([]byte{9}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef("echo"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	if v := mustTerminal(t, e, ref.RunID, store.RunSucceeded); v.Result != "done" {
		t.Fatalf("result %q", v.Result)
	}
	if _, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), CheckpointKey: []byte("short")}); err == nil {
		t.Fatal("a short key was accepted")
	}
}
