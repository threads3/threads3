package govern_test

import (
	"context"
	"fmt"
	"github.com/threads3/threads3/agentkit"
	"os"
	"strings"
	"testing"

	"github.com/threads3/threads3/engine"
	"github.com/threads3/threads3/govern"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/model"
)

// allBuiltins enables every built-in of Config.
const allBuiltins = `{
	"keyword_reply":{"rules":[{"pattern":"hi","reply":"yo"}]},
	"model_limit":{"per_task":10},
	"compact_tool":{},
	"tool_selector":{},
	"tool_search":{},
	"truncate_args":{},
	"clear_tool_results":{},
	"unsupported_content":{"enabled":true},
	"tool_limit":{"per_run":{"bash":5}},
	"tool_retry":{},
	"rubric":{"criteria":["cites sources"]},
	"reply_check":{"rules":[{"pattern":".","must":"match"}]},
	"reply_redact":{"rules":[{"pattern":"secret"}]},
	"pii":{},
	"run_notify":{"url":"https://example.invalid/hook"}
}`

// TestReadmeDocumentsTheBuiltinStack pins the default-stack tables of
// docs/reference.md (## Middleware) and docs/reference.zh-CN.md (## 中间件)
// to the order, phases, hooks, fail modes and permissions the built-ins
// actually declare.
func TestReadmeDocumentsTheBuiltinStack(t *testing.T) {
	c, err := govern.Parse([]byte(allBuiltins))
	if err != nil {
		t.Fatal(err)
	}
	fm := fake.New(fake.Config{})
	chain, err := c.BuildChecked(govern.BuildEnv{
		ResolveModel: func(string) (model.Model, error) { return fm, nil },
		Notify:       func(context.Context, string, engine.AgentResult) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(chain) != len(govern.Catalog()) {
		t.Fatalf("allBuiltins enables %d of %d built-ins: add the new one", len(chain), len(govern.Catalog()))
	}
	reqs := c.Requirements()
	info := agentkit.DescribeChain(chain)
	for _, doc := range []struct{ path, noHooks, capability string }{
		{"../docs/reference.md", "— (tool + prompt)", "(capability)"},
		{"../docs/reference.zh-CN.md", "—（工具 + 提示词）", "（内核）"},
	} {
		var want []string
		for _, e := range info.Entries {
			fail := "closed" // agentkit: an error fails the call unless fail-open
			if e.Fail == "open" {
				fail = "open"
			}
			hooks := strings.Join(e.Hooks, ", ")
			if hooks == "" {
				hooks = doc.noHooks
			}
			var perms []string
			for _, p := range reqs[e.Name] {
				perms = append(perms, string(p))
			}
			want = append(want, fmt.Sprintf("| %d | `%s` | %s | %s | %s |", e.Phase, e.Name, hooks, fail, orDash(strings.Join(perms, ", "))))
		}
		raw, err := os.ReadFile(doc.path)
		if err != nil {
			t.Fatal(err)
		}
		_, rest, ok := strings.Cut(string(raw), "<!-- builtin-stack:start -->")
		block, _, ok2 := strings.Cut(rest, "<!-- builtin-stack:end -->")
		if !ok || !ok2 {
			t.Fatalf("%s: builtin-stack markers missing", doc.path)
		}
		var got []string
		for _, line := range strings.Split(block, "\n") {
			if strings.HasPrefix(line, "| ") && strings.Contains(line, "`") && !strings.Contains(line, doc.capability) {
				got = append(got, strings.TrimSpace(line))
			}
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("%s default-stack table is out of date; want rows:\n%s\n\ngot:\n%s", doc.path, strings.Join(want, "\n"), strings.Join(got, "\n"))
		}
	}
}

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}
