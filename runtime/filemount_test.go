package runtime_test

import (
	"context"
	"sync"
	"testing"

	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
)

type recordingRemote struct {
	mu    sync.Mutex
	calls []string
}

func (r *recordingRemote) Handles(string) bool { return true }
func (r *recordingRemote) Execute(_ context.Context, _, _ string, spec tool.Spec, c tool.Call) (tool.Result, error) {
	r.mu.Lock()
	r.calls = append(r.calls, spec.Name+" "+string(c.Input))
	r.mu.Unlock()
	return tool.TextResult("remote ok", false), nil
}

// A remote-environment run serves mounted file paths in the engine
// (design 21 T3) and sends everything else to the device.
func TestFileMountsStayLocalInRemoteRuns(t *testing.T) {
	mem := &coding.MemoryBackend{}
	reg := regWith(t, deep.CodingTools(coding.Mount{Prefix: "/task/", Backend: mem})...)
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "write_file", []byte(`{"path":"/task/a.md","content":"hi"}`))},
		{Message: toolMsg("c2", "write_file", []byte(`{"path":"b.md","content":"there"}`))},
		{Message: textMsg("done")},
	}})
	rem := &recordingRemote{}
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: reg, Workdir: t.TempDir(), Retry: fastRetry(), Remote: rem,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	def := autoDef("write_file")
	def.Environment = "dev1"
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if b, err := mem.Read(context.Background(), tool.Call{}, "a.md"); err != nil || string(b) != "hi" {
		t.Fatalf("mounted write: %q %v", b, err)
	}
	if len(rem.calls) != 1 || rem.calls[0] != `write_file {"path":"b.md","content":"there"}` {
		t.Fatalf("remote calls: %v", rem.calls)
	}
}
