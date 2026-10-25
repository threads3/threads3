package runtime_test

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/threads3/framework/model"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
)

// A background command dying at startup reports an IsError with its
// output; a healthy one still reports "started".
func TestBgStartEarlyDeath(t *testing.T) {
	var bashT tool.Tool
	for _, tt := range coding.Tools() {
		if tt.Spec().Name == "bash" {
			bashT = tt
		}
	}
	if bashT == nil {
		t.Fatal("no bash tool")
	}
	for _, tc := range []struct {
		cmd      string
		wantErr  bool
		contains string
	}{
		{"cd /nonexistent-dir-xyz && sleep 5", true, "exited immediately"},
		{"sleep 30", false, "started background process"},
	} {
		m := fake.New(fake.Config{Steps: []fake.Step{
			{Message: toolMsg("c1", "bash", json.RawMessage(`{"command":`+strconv.Quote(tc.cmd)+`,"run_in_background":true}`))},
			{Message: textMsg("done")},
		}})
		cfg := runtime.Config{
			Store: testStore(t), DefaultModel: "fake",
			Models: map[string]model.Model{"fake": m},
			Tools:  regWith(t, bashT), Workdir: t.TempDir(), Retry: fastRetry(),
			StateDir: t.TempDir(),
		}
		e, err := runtime.New(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := e.Submit(waitCtx(t), runtime.SubmitRequest{Definition: autoDef("bash"), Input: runtime.TextInput("go")})
		if err != nil {
			t.Fatal(err)
		}
		mustTerminal(t, e, ref.RunID, store.RunSucceeded)
		v, _ := e.Get(waitCtx(t), ref.RunID)
		if len(v.Calls) == 0 || v.Calls[0].Result == nil {
			t.Fatalf("%s: no calls", tc.cmd)
		}
		res := v.Calls[0].Result
		if res.IsError != tc.wantErr || !strings.Contains(res.Content[0].Text, tc.contains) {
			t.Errorf("%s → %+v", tc.cmd, res.Content[0].Text)
		}
		if tc.wantErr && !strings.Contains(res.Content[0].Text, "nonexistent-dir-xyz") {
			t.Errorf("missing command output: %s", res.Content[0].Text)
		}
	}
}
