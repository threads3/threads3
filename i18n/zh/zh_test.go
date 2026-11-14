package zh_test

import (
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/framework/govern"
	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/i18n"
	"github.com/threads3/framework/i18n/zh"
)

var verb = regexp.MustCompile(`%[-+# 0-9.]*[a-zA-Z%]`)

// A translation keeps the verbs of its format in the same order, so
// arguments land where they belong.
func TestVerbsMatch(t *testing.T) {
	for en, cn := range zh.Catalog {
		if !slices.Equal(verb.FindAllString(en, -1), verb.FindAllString(cn, -1)) {
			t.Errorf("%q → %q: verbs differ", en, cn)
		}
	}
}

// Every catalog key is a format the framework still uses (a renamed
// message must be renamed here too).
func TestKeysAreUsed(t *testing.T) {
	out, err := exec.Command("git", "ls-files", "--cached", "--others", "--exclude-standard", "../..").Output()
	if err != nil {
		t.Skip("git unavailable:", err)
	}
	var src strings.Builder
	for _, f := range strings.Fields(string(out)) {
		if strings.HasSuffix(f, ".go") && !strings.HasSuffix(f, "_test.go") && !strings.Contains(f, "i18n/zh/") {
			b, _ := os.ReadFile(f)
			src.Write(b)
		}
	}
	for en := range zh.Catalog {
		if !strings.Contains(src.String(), `"`+strings.ReplaceAll(en, `"`, `\"`)+`"`) {
			t.Errorf("unused catalog key %q", en)
		}
	}
}

func TestChineseMessages(t *testing.T) {
	i18n.SetDefault(zh.Catalog)
	defer i18n.SetDefault(nil)
	_, err := govern.Parse([]byte(`{"tool_retry":{"max_retries":9}}`))
	if err == nil || err.Error() != "工具重试：次数需在 0–5 之间" {
		t.Fatalf("govern: %v", err)
	}
	err = hooks.Policy{Rules: []hooks.Rule{{Event: "mid", Action: "deny"}}}.Validate()
	if err == nil || !strings.HasPrefix(err.Error(), "第 1 条规则：event 必须是") {
		t.Fatalf("hooks: %v", err)
	}
	if c := govern.Catalog(); c[0].Key != "tool_limit" || c[0].Title != "工具调用上限" {
		t.Fatalf("catalog: %+v", c[0])
	}
}
