package remote_test

import (
	"slices"
	"testing"

	"github.com/threads3/framework/govern/remote"
	"github.com/threads3/framework/runtime"
)

// Only the declared hooks are reported, bound or not.
func TestDeclaredHooksOnly(t *testing.T) {
	for _, hooks := range [][]string{{remote.HookAfterToolCall}, {remote.HookBeforeModel, remote.HookAfterAgent}} {
		m := &remote.Middleware{Spec: remote.Spec{ID: "svc", Hooks: hooks}}
		info := runtime.DescribeChain([]runtime.Middleware{remote.Bind(m)})
		if got := info.Entries[0].Hooks; !slices.Equal(got, hooks) {
			t.Fatalf("hooks %v, want %v", got, hooks)
		}
	}
	if w := runtime.LintChain([]runtime.Middleware{&remote.Middleware{Spec: remote.Spec{ID: "none"}}}); len(w) != 1 {
		t.Fatalf("a registration without hooks: %q", w)
	}
}
