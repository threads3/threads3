package govern

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/agentkit"
)

func TestCheckNames(t *testing.T) {
	reg := func(name, built string) {
		Register(CustomEntry{Name: name, Build: func(json.RawMessage, BuildEnv) (agentkit.Middleware, error) {
			return agentkit.BeforeModel(built, func(context.Context, *agentkit.Context) error { return nil }), nil
		}})
		t.Cleanup(func() { Unregister(name) })
	}
	reg("t_audit", "t_audit")
	reg("t_limit", "tool_limit") // builds a middleware named like a built-in
	for raw, want := range map[string]string{
		`{"tool_limit":{"per_run":{"x":1}},"custom":[{"name":"t_audit"}],"external":[{"id":"risk"}]}`:  "",
		`{"tool_limit":{"per_run":{"x":1}},"custom":[{"name":"t_limit"}]}`:                             `"tool_limit" is both a built-in middleware and custom middleware t_limit`,
		`{"reply_check":{"rules":[{"pattern":"a","must":"match"}]},"external":[{"id":"reply_check"}]}`: `"reply_check" is both a built-in middleware and an external middleware`,
		`{"custom":[{"name":"t_audit"}],"external":[{"id":"t_audit"}]}`:                                `"t_audit" is both custom middleware t_audit and an external middleware`,
	} {
		c, err := Parse([]byte(raw))
		if err != nil {
			t.Fatalf("%s: Parse must stay lenient: %v", raw, err)
		}
		err = c.CheckNames()
		if (want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), want)) {
			t.Fatalf("%s: err=%v, want %q", raw, err, want)
		}
	}
}
