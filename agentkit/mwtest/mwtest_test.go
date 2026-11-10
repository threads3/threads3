package mwtest_test

import (
	"context"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/threads3/framework/agentkit"
	"github.com/threads3/framework/agentkit/mwtest"
	"github.com/threads3/framework/agentkit/prebuilt"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/tool"
)

func TestBuiltinsPass(t *testing.T) {
	for _, mw := range []agentkit.Middleware{
		agentkit.HumanInTheLoop(map[string]agentkit.InterruptConfig{"*": {}}),
		agentkit.ModelFallback(fake.New(fake.Config{})),
		agentkit.ModelRetry(2, time.Millisecond),
		prebuilt.ModelCallLimit(prebuilt.ModelCallLimitConfig{Thread: 3}),
		agentkit.Restrict(nil, prebuilt.ModelCallLimit(prebuilt.ModelCallLimitConfig{Thread: 1})),
	} {
		t.Run(mw.Name(), func(t *testing.T) { mwtest.Check(t, mw) })
	}
}

func TestCatchesViolations(t *testing.T) {
	random := agentkit.BeforeModel("random", func(_ context.Context, c *agentkit.Context) error {
		c.Write(agentkit.Messages.Set([]schema.Message{agentkit.UserText(strings.Repeat("x", rand.IntN(100)+1))}))
		return nil
	})
	mutReq := agentkit.WrapModelCall("mut_req", func(ctx context.Context, r *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
		r.System += " changed"
		return next(ctx, r)
	})
	mutCall := agentkit.WrapToolCall("mut_call", func(ctx context.Context, c *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
		c.Input = []byte(`{"q":"other"}`)
		return next(ctx, c)
	})
	for _, c := range []struct {
		mw   agentkit.Middleware
		want string
	}{{random, "not deterministic"}, {mutReq, "in place"}, {mutCall, "in place"}} {
		ps := mwtest.Problems(c.mw)
		if !strings.Contains(strings.Join(ps, "\n"), c.want) {
			t.Errorf("%s: problems %q, want %q", c.mw.Name(), ps, c.want)
		}
	}
}
