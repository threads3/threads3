package runtime_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/sandbox"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// DefaultSandbox / RequireSandbox: the multi-tenant posture of servers.
func TestDefaultAndRequiredSandbox(t *testing.T) {
	for _, tc := range []struct {
		name     string
		def      sandbox.Mode
		dflt     sandbox.Mode
		require  bool
		wantMode sandbox.Mode // "" = no sandbox spec
		refused  bool
	}{
		{"historical: empty means none", "", "", false, "", false},
		{"empty takes the default", "", sandbox.ModeWorkspaceWrite, false, sandbox.ModeWorkspaceWrite, false},
		{"explicit mode wins over the default", sandbox.ModeReadOnly, sandbox.ModeWorkspaceWrite, true, sandbox.ModeReadOnly, false},
		{"required: none is refused", sandbox.ModeNone, sandbox.ModeWorkspaceWrite, true, "", true},
		{"required: empty without default is refused", "", "", true, "", true},
		{"none allowed when not required", sandbox.ModeNone, sandbox.ModeWorkspaceWrite, false, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var runs atomic.Int32
			var seen *sandbox.Spec
			sh := funcTool("sh", tool.EffectExec, func(ctx context.Context, c tool.Call) (tool.Result, error) {
				runs.Add(1)
				seen = c.Sandbox
				return tool.Result{Content: []schema.Block{{Type: schema.BlockText, Text: "ran"}}}, nil
			})
			cfg := runtime.Config{Store: testStore(t), DefaultModel: "fake", Tools: regWith(t, sh), Workdir: t.TempDir(), Retry: fastRetry(),
				Models:         map[string]model.Model{"fake": fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "sh", json.RawMessage(`{}`))}, {Message: textMsg("done")}}})},
				DefaultSandbox: tc.dflt, RequireSandbox: tc.require}
			e, err := runtime.New(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			def := autoDef("sh")
			def.Sandbox = tc.def
			ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("go")})
			if err != nil {
				t.Fatal(err)
			}
			v, err := e.WaitTerminal(context.Background(), ref.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.refused {
				if runs.Load() != 0 || !strings.Contains(callText(v, 0), "unsandboxed execution is disabled") {
					t.Fatalf("runs=%d result=%q", runs.Load(), callText(v, 0))
				}
				return
			}
			if runs.Load() != 1 {
				t.Fatalf("tool did not run: %q", callText(v, 0))
			}
			got := sandbox.Mode("")
			if seen != nil {
				got = seen.Mode
			}
			if got != tc.wantMode {
				t.Fatalf("sandbox mode %q, want %q", got, tc.wantMode)
			}
		})
	}
}
