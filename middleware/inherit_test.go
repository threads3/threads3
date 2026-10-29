package middleware_test

import (
	"encoding/json"
	"testing"

	"github.com/threads3/framework/middleware"
)

func cfg(t *testing.T, raw string) middleware.Config {
	t.Helper()
	c, err := middleware.Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestInheritDefaultsOwnWinsAndExplicitLists(t *testing.T) {
	parent := cfg(t, `{"reply_redact":{"rules":[{"pattern":"\\d{11}"}]},"reply_check":{"rules":[{"pattern":"机密","must":"not_match"}]},"tool_limit":{"per_run":{"bash":3}},
		"external":[{"id":"risk","revision":2},{"id":"audit","revision":1}]}`)
	child := cfg(t, `{"reply_check":{"rules":[{"pattern":"child","must":"not_match"}]},"external":[{"id":"audit","revision":9}]}`)
	got := middleware.Inherit(parent, child)
	b, _ := json.Marshal(got)
	if got.ReplyRedact == nil || got.ToolLimit != nil {
		t.Fatalf("default inherits the output guards only: %s", b)
	}
	if string(mustJSON(got.ReplyCheck)) != string(mustJSON(child.ReplyCheck)) {
		t.Fatalf("the child's own entry wins: %s", b)
	}
	if len(got.External) != 2 || got.External[0].ID != "audit" || got.External[0].Revision != 9 || got.External[1].ID != "risk" || got.External[1].Revision != 2 {
		t.Fatalf("externals: %+v", got.External)
	}
	none := []string{}
	parent.SubagentInherit = &none
	if got := middleware.Inherit(parent, middleware.Config{}); !got.Empty() {
		t.Fatalf("an empty list inherits nothing: %s", mustJSON(got))
	}
	only := []string{"tool_limit", "external:risk"}
	parent.SubagentInherit = &only
	got = middleware.Inherit(parent, middleware.Config{})
	if got.ToolLimit == nil || got.ReplyRedact != nil || len(got.External) != 1 || got.External[0].ID != "risk" {
		t.Fatalf("explicit list: %s", mustJSON(got))
	}
	if _, err := middleware.Parse([]byte(`{"subagent_inherit":["no_such_thing"]}`)); err == nil {
		t.Fatal("unknown inherit names must be rejected")
	}
	if _, err := middleware.Parse([]byte(`{"subagent_inherit":["reply_redact","custom:x","external:*"]}`)); err != nil {
		t.Fatal(err)
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func TestPlacesMoveBuiltins(t *testing.T) {
	c := cfg(t, `{"keyword_reply":{"rules":[{"pattern":"hi","reply":"hello"}]},"model_limit":{"per_task":5}}`)
	names := func(c middleware.Config) []string {
		mws, err := c.BuildChecked(middleware.BuildEnv{})
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, m := range mws {
			out = append(out, m.Name())
		}
		return out
	}
	if got := names(c); got[0] != "keyword_reply" || got[1] != "model_limit" {
		t.Fatalf("default order %v", got)
	}
	c = cfg(t, `{"keyword_reply":{"rules":[{"pattern":"hi","reply":"hello"}]},"model_limit":{"per_task":5},"places":{"model_limit":{"phase":10,"before":["keyword_reply"]}}}`)
	if got := names(c); got[0] != "model_limit" || got[1] != "keyword_reply" {
		t.Fatalf("moved order %v", got)
	}
	// moving across phases without saying so contradicts the built-in's phase
	if _, err := middleware.Parse([]byte(`{"keyword_reply":{"rules":[{"pattern":"hi","reply":"hello"}]},"model_limit":{"per_task":5},"places":{"model_limit":{"before":["keyword_reply"]}}}`)); err == nil {
		t.Fatal("a contradicting placement must be refused when the config is saved")
	}
	for _, bad := range []string{`{"places":{"nope":{}}}`, `{"places":{"model_limit":{"phase":15}}}`} {
		if _, err := middleware.Parse([]byte(bad)); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}
