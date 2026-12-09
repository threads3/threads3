package deep

import (
	"context"
	"slices"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

type modelFallback struct{ models []model.Model }

// ModelFallback tries fallback models in order when a model call fails in a
// way that can be retried on another provider or model. Failover is only
// transparent before the primary emitted any stream event; after partial
// output has been published, retrying elsewhere could duplicate visible text
// or tool-call fragments, so the original error remains authoritative. The
// chosen successful exchange is memoized with the durable model step, so
// replay does not repeat earlier failed attempts.
func ModelFallback(models ...model.Model) agent.Middleware {
	return modelFallback{models: slices.Clone(models)}
}

func (modelFallback) Name() string { return "model_fallback" }

func (f modelFallback) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		resp, err := next(ctx, req)
		if err == nil || !model.Fallbackable(err) || agent.ModelStreamStarted(ctx) {
			return resp, err
		}
		for _, m := range f.models {
			if m == nil {
				continue
			}
			resp, err = callModelOnce(ctx, m, req)
			if err == nil || !model.Fallbackable(err) {
				return resp, err
			}
		}
		return nil, err
	}
}

func callModelOnce(ctx context.Context, m model.Model, req *agent.ModelRequest) (*agent.ModelResponse, error) {
	st, err := m.Stream(ctx, req)
	if err != nil {
		return nil, err
	}
	msg, err := model.Collect(st, nil)
	if err != nil {
		return nil, err
	}
	if msg == nil {
		return nil, schema.Errorf(schema.CodeProviderUnavailable, "model returned no message")
	}
	// Mirror the agent's normal model-call normalization. Provider adapters
	// are allowed to omit identity in streaming responses, and cost/budget
	// accounting depends on the committed assistant message naming the model
	// that actually produced it — especially when that model is a fallback.
	info := m.Info()
	if msg.Provider == "" {
		msg.Provider = info.Provider
	}
	if msg.Model == "" {
		msg.Model = info.Model
	}
	if len((&agent.ModelResponse{Message: *msg}).ToolCalls()) != 0 && msg.StopReason != schema.StopToolUse {
		return nil, schema.Errorf(schema.CodeProviderUnavailable, "model returned tool calls with stop reason %q", msg.StopReason)
	}
	return &agent.ModelResponse{Message: *msg, End: msg.StopReason != schema.StopToolUse}, nil
}
