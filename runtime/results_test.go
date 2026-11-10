package runtime_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/threads3/framework/blob"
	"github.com/threads3/framework/deep"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
)

// Offloaded tool output is a read-only file under /results/ for the
// coding file tools (design 21 T3), with read_blob's access rule.
func TestResultsMount(t *testing.T) {
	var lines []string
	for i := 1; i <= 3000; i++ {
		lines = append(lines, "line "+strings.Repeat("x", 10)+" #"+itoa(i))
	}
	lines[1999] = "the needle is here"
	content := strings.Join(lines, "\n")
	sum := sha256.Sum256([]byte(content))
	path := "/results/" + hex.EncodeToString(sum[:]) + ".txt"

	st := testStore(t)
	blobs := blob.Open(filepath.Join(t.TempDir(), "blobs"))
	big := funcTool("big", tool.EffectReadOnly, func(ctx context.Context, c tool.Call) (tool.Result, error) {
		return tool.TextResult(content, false), nil
	})
	reg := regWith(t, append(deep.CodingTools(runtime.ResultsMount(st, blobs)), big)...)
	in := func(v any) json.RawMessage { b, _ := json.Marshal(v); return b }
	fm := fake.New(fake.Config{Steps: []fake.Step{
		{Message: toolMsg("c1", "big", in(map[string]any{}))},
		{Message: toolMsg("c2", "read_file", in(map[string]any{"path": path, "offset": 1999, "limit": 2}))},
		{Message: toolMsg("c3", "grep", in(map[string]any{"pattern": "needle", "path": "/results/"}))},
		{Message: toolMsg("c4", "list_dir", in(map[string]any{"path": "/results"}))},
		{Message: toolMsg("c5", "write_file", in(map[string]any{"path": path, "content": "x"}))},
		{Message: textMsg("done")},
	}})
	e, err := runtime.New(context.Background(), runtime.Config{
		Store: st, DefaultModel: "fake", Models: map[string]model.Model{"fake": fm},
		Tools: reg, Workdir: t.TempDir(), Retry: fastRetry(), Blobs: blobs, ResultsMount: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{
		Definition: autoDef("big", "read_file", "grep", "list_dir", "write_file"), Input: runtime.TextInput("go")})
	if err != nil {
		t.Fatal(err)
	}
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	out := map[string]string{}
	bad := map[string]bool{}
	for _, c := range v.Calls {
		if c.Result != nil {
			for _, b := range c.Result.Content {
				out[c.CallID] += b.Text
			}
			bad[c.CallID] = c.Result.IsError
		}
	}
	if !strings.Contains(out["c1"], "read_file / grep "+path) {
		t.Fatalf("marker: %s", out["c1"][len(out["c1"])/2-400:len(out["c1"])/2+400])
	}
	if !strings.Contains(out["c2"], "  2000\tthe needle is here") || bad["c2"] {
		t.Fatalf("read_file: %q", out["c2"])
	}
	if strings.TrimSpace(out["c3"]) != path+":2000:the needle is here" {
		t.Fatalf("grep: %q", out["c3"])
	}
	if !strings.Contains(out["c4"], strings.TrimPrefix(path, "/results/")+"\t") {
		t.Fatalf("list_dir: %q", out["c4"])
	}
	if !bad["c5"] || !strings.Contains(out["c5"], "read-only") {
		t.Fatalf("write_file: %q", out["c5"])
	}
	// the task's runs can read it, another task cannot
	if b, err := runtime.ResultFiles(st, blobs).Read(context.Background(), tool.Call{Scope: "local", RunID: ref.RunID},
		strings.TrimPrefix(path, "/results/")); err != nil || string(b) != content {
		t.Fatalf("own read: %v", err)
	}
	other, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: autoDef(), Input: runtime.TextInput("x")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.ResultFiles(st, blobs).Read(context.Background(), tool.Call{Scope: "local", RunID: other.RunID},
		strings.TrimPrefix(path, "/results/")); err == nil {
		t.Fatal("another task read the result")
	}
}

func itoa(i int) string {
	b, _ := json.Marshal(i)
	return string(b)
}
