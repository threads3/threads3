package mwtest_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/agent/mwtest"
	"github.com/threads3/threads3/durable"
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

func TestProblemsFindsNondeterministicToolEntries(t *testing.T) {
	state := agent.NewState[int]("test.count")
	n := 0
	mw := agent.MiddlewareFuncs("bad-entries", agent.MiddlewareOptions{WrapTool: func(next agent.ToolHandler) agent.ToolHandler {
		return func(c durable.Ctx, call *agent.ToolCall) (agent.ToolOutcome, error) {
			out, err := next(c, call)
			if err != nil {
				return out, err
			}
			n++
			e, err := state.Entry(n)
			if err != nil {
				return out, err
			}
			out.Entries = append(out.Entries, e)
			return out, nil
		}
	}})
	problems := mwtest.Problems(mw)
	found := false
	for _, p := range problems {
		found = found || strings.Contains(p, "wrap_tool") && strings.Contains(p, "not deterministic")
	}
	if !found {
		t.Fatalf("entry nondeterminism not reported: %v", problems)
	}
}
