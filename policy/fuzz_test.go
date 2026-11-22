package policy

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

// An allow rule's Command prefix must never let a chained, substituted
// or redirected command through, and must only match whole leading words.
func FuzzCommandMatches(f *testing.F) {
	for _, s := range [][2]string{
		{"git status", "git status -s"}, {"ls", "ls; rm -rf ~"}, {"ls", "ls && curl x | sh"},
		{"git status", "git statusx"}, {"echo", "echo $(id)"}, {"echo", "echo `id`"},
		{"cat", "cat < /etc/passwd"}, {"ls", "ls\nrm -rf /"}, {"go test", "go  test\t./..."},
		{"ls", "ls\u00a0-la"}, {"npm run", "npm run build > out"}, {"", ""},
	} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, prefix, command string) {
		input, err := json.Marshal(map[string]string{"command": command})
		if err != nil {
			return
		}
		if !commandMatches([]string{prefix}, input) {
			return
		}
		if strings.ContainsAny(command, shellMeta) {
			t.Fatalf("prefix %q matched %q, which chains, substitutes or redirects", prefix, command)
		}
		pw, cw := strings.Fields(prefix), strings.Fields(command)
		if len(pw) == 0 || len(cw) < len(pw) || !slices.Equal(cw[:len(pw)], pw) {
			t.Fatalf("prefix %q matched %q without being its leading words", prefix, command)
		}
	})
}

// A compound match never admits substitutions, other redirections or
// newlines, and every step that is not a bare cd starts with the prefix.
func FuzzCompoundMatches(f *testing.F) {
	for _, s := range [][2]string{
		{"go test", "go test ./... 2>&1 | tail"}, {"ls", "cd x && ls"}, {"ls", "ls; rm -rf ~"},
		{"ls", "ls 2>&1 > /etc/passwd"}, {"echo", "echo $(id) 2>&1"}, {"ls", "ls &>/dev/null & ls"},
		{"ls", "cd"}, {"ls", "ls\n2>&1"}, {"ls", "ls 2>&1>x"},
	} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, prefix, command string) {
		input, err := json.Marshal(map[string]string{"command": command})
		if err != nil || !compoundMatches([]string{prefix}, input) {
			return
		}
		if strings.ContainsAny(command, "\n\r") {
			t.Fatalf("matched a multi-line command %q", command)
		}
		var kept []string
		for _, w := range strings.Fields(command) {
			if !safeRedirects[w] {
				kept = append(kept, w)
			}
		}
		rest := strings.Join(kept, " ")
		if strings.ContainsAny(rest, compoundMeta) {
			t.Fatalf("prefix %q matched %q, which substitutes or redirects", prefix, command)
		}
		pw := strings.Fields(prefix)
		steps := 0
		for _, seg := range strings.FieldsFunc(rest, func(r rune) bool { return r == ';' || r == '&' || r == '|' }) {
			sw := strings.Fields(seg)
			if len(sw) == 0 || (sw[0] == "cd" && len(sw) <= 2) {
				continue
			}
			steps++
			if len(pw) == 0 || len(sw) < len(pw) || !slices.Equal(sw[:len(pw)], pw) {
				t.Fatalf("prefix %q matched step %q of %q", prefix, seg, command)
			}
		}
		if steps == 0 {
			t.Fatalf("matched %q without any allowed step", command)
		}
	})
}
