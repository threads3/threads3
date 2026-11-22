package permissions

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/threads3/threads3/policy"
)

func write(t *testing.T, p string, v any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(v)
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoaderLayers(t *testing.T) {
	cd, ws := t.TempDir(), t.TempDir()
	l := NewLoader(cd, ws)
	write(t, UserPath(cd), file{Rules: []policy.Rule{{Tool: "bash", Decision: "allow", Command: []string{"go test"}}}})
	write(t, LocalPath(ws), file{Rules: []policy.Rule{{Tool: "mcp__x", Decision: "allow"}}})
	write(t, SharedPath(ws), file{Rules: []policy.Rule{
		{Tool: "bash", Decision: "allow", Command: []string{"make"}},
		{Tool: "bash:*", Decision: "deny"},
	}})
	// untrusted: shared allow rules skipped, shared deny kept
	if rules := l.Rules(); len(rules) != 3 {
		t.Fatalf("rules: %+v", rules)
	}
	if err := l.Trust(); err != nil {
		t.Fatal(err)
	}
	if rules := l.Rules(); len(rules) != 4 {
		t.Fatalf("trusted rules: %+v", rules)
	}
	// an outside edit loses the pin; Set re-pins (API edits are the user's)
	write(t, SharedPath(ws), file{Rules: []policy.Rule{{Tool: "bash", Decision: "allow", Command: []string{"x"}}}})
	if len(l.Rules()) != 2 {
		t.Fatalf("edited shared file must drop its allow rules")
	}
	if err := l.Set(ScopeShared, []policy.Rule{{Tool: "web_fetch", Decision: "ask"}}); err != nil {
		t.Fatal(err)
	}
	if st := l.State(); !st.SharedTrusted || !st.SharedExists || len(st.SharedRules) != 1 {
		t.Fatalf("state: %+v", st)
	}
}

func TestCheck(t *testing.T) {
	good := []policy.Rule{{Tool: "bash:outside_sandbox", Decision: "allow", Command: []string{"npm install"}}}
	if err := Check(good); err != nil {
		t.Fatal(err)
	}
	for _, r := range []policy.Rule{
		{Tool: "", Decision: "allow"},
		{Tool: "x", Decision: "maybe"},
		{Tool: "bash", Decision: "deny", Command: []string{"ls"}},
		{Tool: "web_fetch", Decision: "allow", Command: []string{"x"}},
		{Tool: "bash", Decision: "allow", Command: []string{"   "}},
		{Tool: "[", Decision: "allow"},
	} {
		if err := Check([]policy.Rule{r}); err == nil {
			t.Fatalf("%+v must be rejected", r)
		}
	}
}

func TestSuggest(t *testing.T) {
	cases := map[string][]string{
		"go test ./...":                       {"go test"},
		"git status -s":                       {"git status"},
		"ls -la && pwd":                       {"ls", "pwd"},
		"cd web && pnpm test 2>&1 | tail -20": {"pnpm test", "tail"},
		"rm -rf ./tmp":                        {"rm -rf ./tmp"},
		"npm run build && npm run build":      {"npm run"},
		"go test $(id)":                       {"go test $(id)"},
	}
	for cmd, want := range cases {
		got := Suggest(cmd)
		if len(got) != len(want) {
			t.Fatalf("%q: %v want %v", cmd, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%q: %v want %v", cmd, got, want)
			}
		}
	}
}
