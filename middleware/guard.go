package middleware

import (
	"context"

	"github.com/threads3/framework/hooks"
	"github.com/threads3/framework/runtime"
)

// Guard turns a declarative tool policy (hooks.Policy: deny / ask /
// webhook before a call, redact / append / error / truncate / webhook
// after it) into middleware with before_tool_call / after_tool_call hooks.
type Guard struct {
	Label  string
	Runner *hooks.PolicyRunner
}

// NewGuard validates p and builds its guard (effectOf may be nil).
func NewGuard(label string, p hooks.Policy, effectOf func(string) string, opts ...hooks.Option) (*Guard, error) {
	r, err := hooks.NewPolicyRunner(p, effectOf, opts...)
	if err != nil {
		return nil, err
	}
	return &Guard{Label: label, Runner: r}, nil
}

func (g *Guard) Name() string {
	if g.Label != "" {
		return g.Label
	}
	return "tool_guard"
}

func (g *Guard) BeforeToolCall(ctx context.Context, c *runtime.ToolCall) hooks.PreOutcome {
	return g.Runner.Pre(ctx, c.Spec.Name, c.Input, c.RunID, c.TaskID, "")
}

func (g *Guard) AfterToolCall(ctx context.Context, c *runtime.ToolCall, text string, isErr bool) hooks.PostOutcome {
	return g.Runner.Post(ctx, c.Spec.Name, c.Input, c.RunID, c.TaskID, "", text, isErr)
}
