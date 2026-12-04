package mwtest_test

import (
	"context"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agent/mwtest"
)

func TestCheckCleanMiddleware(t *testing.T) {
	mw := agent.MiddlewareFuncs("upper", agent.MiddlewareOptions{WrapModel: func(next agent.ModelHandler) agent.ModelHandler {
		return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
			cp := *req
			cp.System += "!"
			return next(ctx, &cp)
		}
	}})
	mwtest.Check(t, mw)
}

func TestProblemsFindsInPlaceMutation(t *testing.T) {
	mw := agent.MiddlewareFuncs("bad", agent.MiddlewareOptions{WrapModel: func(next agent.ModelHandler) agent.ModelHandler {
		return func(ctx context.Context, req *agent.ModelRequest) (*agent.ModelResponse, error) {
			req.System += "!"
			return next(ctx, req)
		}
	}})
	problems := mwtest.Problems(mw)
	if len(problems) == 0 {
		t.Fatal("no problems reported")
	}
}
