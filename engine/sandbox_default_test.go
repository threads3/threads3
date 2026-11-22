package engine_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/engine"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/policy"
	"github.com/threads3/threads3/sandbox"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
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
			cfg := engine.Config{Store: testStore(t), DefaultModel: "fake", Tools: regWith(t, sh), Workdir: t.TempDir(), Retry: fastRetry(),
				Models:         map[string]model.Model{"fake": fake.New(fake.Config{Steps: []fake.Step{{Message: toolMsg("c1", "sh", json.RawMessage(`{}`))}, {Message: textMsg("done")}}})},
				DefaultSandbox: tc.dflt, RequireSandbox: tc.require}
			e, err := engine.New(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			def := autoDef("sh")
			def.Sandbox = tc.def
			ref, err := e.Submit(context.Background(), engine.SubmitRequest{Definition: def, Input: engine.TextInput("go")})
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

// A call classified outside_sandbox asks in auto-edit (sandboxed exec
// otherwise runs unasked) and, once approved, runs without the sandbox;
// full-auto denies it and RequireSandbox refuses it.
func TestOutsideSandboxEscalation(t *testing.T) {
	classify := func(in json.RawMessage) string {
		var a struct{ Out bool }
		_ = json.Unmarshal(in, &a)
		if a.Out {
			return tool.ClassOutsideSandbox
		}
		return ""
	}
	for _, tc := range []struct {
		name    string
		mode    policy.Mode
		require bool
		want    string // "ask" | "deny"
	}{
		{"auto-edit asks", policy.ModeAutoEdit, false, "ask"},
		{"full-auto denies", policy.ModeFullAuto, false, "deny"},
		{"required sandbox denies", policy.ModeAutoEdit, true, "deny"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen []*sandbox.Spec
			sh := tool.Func(tool.Spec{Name: "sh", Version: "1", Effect: tool.EffectExec, Description: "t", Classify: classify},
				func(ctx context.Context, c tool.Call) (tool.Result, error) {
					seen = append(seen, c.Sandbox)
					return tool.TextResult("ran", false), nil
				})
			cfg := engine.Config{Store: testStore(t), DefaultModel: "fake", Tools: regWith(t, sh), Workdir: t.TempDir(), Retry: fastRetry(),
				Models: map[string]model.Model{"fake": fake.New(fake.Config{Steps: []fake.Step{
					{Message: toolMsg("c1", "sh", json.RawMessage(`{}`))},
					{Message: toolMsg("c2", "sh", json.RawMessage(`{"out":true}`))},
					{Message: textMsg("done")}}})},
				RequireSandbox: tc.require}
			e, err := engine.New(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			def := autoDef("sh")
			def.Policy.Mode = tc.mode
			def.Sandbox = sandbox.ModeWorkspaceWrite
			ref, err := e.Submit(context.Background(), engine.SubmitRequest{Definition: def, Input: engine.TextInput("go")})
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "ask" {
				v, err := e.Wait(waitCtx(t), ref.RunID)
				if err != nil || len(v.Pending) != 1 || v.Pending[0].CallID != "c2" || len(seen) != 1 {
					t.Fatalf("want one pending outside_sandbox call after the sandboxed one: pending=%+v seen=%d %v", v.Pending, len(seen), err)
				}
				if err := e.Decide(context.Background(), engine.Decision{CallID: "c2", Approve: true, Actor: "tester"}); err != nil {
					t.Fatal(err)
				}
			}
			v, err := e.WaitTerminal(context.Background(), ref.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if len(seen) == 0 || seen[0] == nil || seen[0].Mode != sandbox.ModeWorkspaceWrite {
				t.Fatalf("the plain call must stay sandboxed: %+v", seen)
			}
			switch tc.want {
			case "ask":
				if len(seen) != 2 || seen[1] != nil {
					t.Fatalf("the approved call must run without the sandbox: %+v", seen)
				}
			case "deny":
				if len(seen) != 1 || !strings.Contains(callText(v, 1), "outside the sandbox") {
					t.Fatalf("seen=%d result=%q", len(seen), callText(v, 1))
				}
			}
		})
	}
}
