package coding

import (
	"encoding/json"
	"testing"
)

func TestClassifyCommand(t *testing.T) {
	positive := []string{
		"git checkout notes.go",
		"cd sub && git checkout -- .",
		"git -C repo reset --hard HEAD~1",
		"FOO=1 git clean -fdx",
		"bash -c 'git restore x'",
		"git stash drop",
		"git stash clear",
		"git checkout -f main",
		"git checkout -p HEAD",
		"git switch --discard-changes main",
		"git switch -f main",
		"git restore x",
		"env FOO=1 sudo git reset --merge",
		"git clean --force -d",
		"sh -c 'git checkout .'",
	}
	negative := []string{
		"git checkout main",
		"git checkout -b feat/x",
		"git checkout --orphan scratch",
		"git restore --staged a.go",
		"git restore -S a.go",
		"git clean -n",
		"git status",
		`echo "git reset --hard"`,
		`grep -r "git checkout ." .`,
		"git log --oneline",
		"go test ./...",
		"git stash",
		"git stash pop",
		"git reset --soft HEAD~1",
		"git reset --mixed",
		"git switch other-branch",
		"git checkout HEAD~2",
	}
	for _, c := range positive {
		if got := classifyCommand(c); got != "git_discard" {
			t.Errorf("positive %q → %q", c, got)
		}
	}
	for _, c := range negative {
		if got := classifyCommand(c); got != "" {
			t.Errorf("negative %q → %q", c, got)
		}
	}
}

func TestClassifyOutsideSandbox(t *testing.T) {
	cases := map[string]string{
		`{"command":"npm install","outside_sandbox":true}`:                     "outside_sandbox",
		`{"command":"git checkout .","outside_sandbox":true}`:                  "git_discard",
		`{"command":"git status"}`:                                             "",
		`{"command":"npm install","outside_sandbox":false}`:                    "",
		`{"command":"npm install","outside_sandbox":true,"justification":"x"}`: "outside_sandbox",
	}
	for in, want := range cases {
		if got := classifyBash(json.RawMessage(in)); got != want {
			t.Errorf("%s → %q, want %q", in, got, want)
		}
	}
}
