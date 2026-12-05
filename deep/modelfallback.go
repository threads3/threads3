package deep

import (
	"context"
	"slices"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

type modelFallback struct{ models []model.Model }

// ModelFallback tries fallback models in order when a model call fails
// retryably. The chosen successful exchange is memoized with the durable
// model step, so replay does not repeat earlier failed attempts.
func ModelFallback(models ...model.Model) agent.Middleware {
	return modelFallback{models: slices.Clone(models)}
}

func (modelFallback) Name() string { return "model_fallback" }

func (f modelFallback) WrapModel(next agent.ModelHandler) agent.ModelHandler {
	return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
		resp, err := next(ctx, req)
		if err == nil || !schema.IsRetryable(err) {
			return resp, err
		}
		for _, m := range f.models {
			if m == nil {
				continue
			}
			resp, err = callModelOnce(ctx, m, req)
			if err == nil || !schema.IsRetryable(err) {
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
	return &agent.ModelResponse{Message: *msg, End: msg.StopReason != schema.StopToolUse}, nil
}
