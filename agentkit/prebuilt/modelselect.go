package prebuilt

import (
	"context"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/model"
)

// ModelSelect picks the model of each call at run time (Deep Agents'
// "select a model at runtime"): pick sees the request (its runtime
// context, messages, tools) and returns a model, or nil to keep the
// agent's. E.g. a cheaper model for short follow-ups, a user's chosen
// model from the runtime context.
func ModelSelect(pick func(ctx context.Context, r *agentkit.ModelRequest) model.Model) agentkit.Middleware {
	return agentkit.WrapModelCall("model_select", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		if m := pick(ctx, r); m != nil {
			cp := *r
			cp.Model = m
			return next(ctx, &cp)
		}
		return next(ctx, r)
	})
}
