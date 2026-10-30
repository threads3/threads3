package runtime_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

// typo means to be a before_model hook but has the wrong signature.
type typo struct{}

func (typo) Name() string                                         { return "typo" }
func (typo) BeforeModel(ctx context.Context, c runtime.ModelCall) {}

// adapter has every tool hook method but only takes part in one.
type adapter struct{}

func (adapter) Name() string    { return "adapter" }
func (adapter) Hooks() []string { return []string{"before_model"} }
func (adapter) BeforeModel(ctx context.Context, c *runtime.ModelCall) error {
	return nil
}
func (adapter) PrepareToolCall(ctx context.Context, c *runtime.ToolCall) (json.RawMessage, error) {
	return nil, nil
}
func (adapter) WrapToolCall(ctx context.Context, c *runtime.ToolCall, next runtime.ToolNext) (tool.Result, error) {
	return next(ctx)
}

func TestLintChain(t *testing.T) {
	ok := runtime.BeforeModel("ok", func(ctx context.Context, c *runtime.ModelCall) error { return nil })
	toolsOnly := &runtime.FuncMiddleware{ID: "tools", ToolsList: []tool.Tool{echoTool()}}
	empty := &runtime.FuncMiddleware{ID: "empty"}
	dup := runtime.AfterModel("ok", func(ctx context.Context, c *runtime.ModelCall, msg *schema.Message) error { return nil })
	got := runtime.LintChain([]runtime.Middleware{ok, toolsOnly, typo{}, empty, dup, adapter{}})
	want := []string{`"typo"`, `"empty"`, `"ok": the name is used more than once`}
	if len(got) != len(want) {
		t.Fatalf("got %d warnings: %q", len(got), got)
	}
	for _, w := range want {
		if !slices.ContainsFunc(got, func(g string) bool { return strings.Contains(g, w) }) {
			t.Fatalf("missing %s in %q", w, got)
		}
	}
	if runtime.LintChain([]runtime.Middleware{ok, toolsOnly, adapter{}}) != nil {
		t.Fatal("a sound chain has warnings")
	}
	// the chain description (middleware.chain event) carries them
	if info := runtime.DescribeChain([]runtime.Middleware{ok, empty}); len(info.Warnings) != 1 || !strings.Contains(info.Warnings[0], `"empty"`) {
		t.Fatalf("chain warnings %q", info.Warnings)
	}
}

func TestHookListerDecidesReportedHooks(t *testing.T) {
	info := runtime.DescribeChain([]runtime.Middleware{adapter{}, runtime.WrapToolCall("w", func(ctx context.Context, c *runtime.ToolCall, next runtime.ToolNext) (tool.Result, error) {
		return next(ctx)
	})})
	if h := info.Entries[0].Hooks; !slices.Equal(h, []string{"before_model"}) {
		t.Fatalf("adapter hooks %v", h)
	}
	if h := info.Entries[1].Hooks; !slices.Equal(h, []string{"wrap_tool_call"}) {
		t.Fatalf("func hooks %v", h)
	}
}
