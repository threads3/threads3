package remote_test

import (
	"slices"
	"testing"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/govern/remote"
)

// Only the declared hooks are reported, mapped onto agentkit's.
func TestDeclaredHooksOnly(t *testing.T) {
	for hooks, want := range map[string][2][]string{
		"tool":  {{remote.HookAfterToolCall}, {"wrap_tool_call"}},
		"model": {{remote.HookBeforeModel, remote.HookAfterAgent}, {"wrap_model_call", "after_agent"}},
	} {
		m := &remote.Middleware{Spec: remote.Spec{ID: "svc", Hooks: want[0]}}
		if got := m.Hooks(); !slices.Equal(got, want[0]) {
			t.Fatalf("%s: declared %v, want %v", hooks, got, want[0])
		}
		if got := agentkit.DescribeChain([]agentkit.Middleware{m.Agentkit()}).Entries[0].Hooks; !slices.Equal(got, want[1]) {
			t.Fatalf("%s: agentkit hooks %v, want %v", hooks, got, want[1])
		}
	}
	if w := agentkit.LintChain([]agentkit.Middleware{(&remote.Middleware{Spec: remote.Spec{ID: "none"}}).Agentkit()}); len(w) != 1 {
		t.Fatalf("a registration without hooks: %q", w)
	}
}
