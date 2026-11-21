// Package agenttest provides concise test assertions and tool spies for
// testing agentkit and deep agents offline alongside integrations/model/fake.
package agenttest

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/agentkit/trajectory"
	"github.com/threads3/threads3/tool"
)

// AssertText fails t if res is nil or its final assistant text does not
// contain wantSubstr.
func AssertText(t testing.TB, res *agentkit.Result, wantSubstr string) {
	t.Helper()
	if res == nil {
		t.Fatal("agenttest: nil result")
		return
	}
	got := res.Text()
	if !strings.Contains(got, wantSubstr) {
		t.Fatalf("agenttest: result text %q does not contain %q", got, wantSubstr)
	}
}

// AssertOutput decodes the structured output of type T from res and fails
// t if none was produced or decoding fails.
func AssertOutput[T any](t testing.TB, res *agentkit.Result) T {
	t.Helper()
	if res == nil {
		t.Fatal("agenttest: nil result")
		var zero T
		return zero
	}
	out, err := agentkit.Output[T](res)
	if err != nil {
		t.Fatalf("agenttest: decode structured output: %v", err)
	}
	return out
}

// AssertToolCalled fails t if the agent did not call name (or, when
// wantArgs is given, no call to name satisfied the JSON subset match).
func AssertToolCalled(t testing.TB, res *agentkit.Result, name string, wantArgs ...map[string]any) {
	t.Helper()
	if res == nil {
		t.Fatal("agenttest: nil result")
		return
	}
	var raw json.RawMessage
	if len(wantArgs) > 0 && wantArgs[0] != nil {
		b, err := json.Marshal(wantArgs[0])
		if err != nil {
			t.Fatalf("agenttest: marshal wantArgs: %v", err)
			return
		}
		raw = b
	}
	actual := trajectory.Of(res.Messages)
	if err := trajectory.Match(actual, []trajectory.Call{{Name: name, Args: raw}}, trajectory.Superset); err != nil {
		t.Fatalf("agenttest: %v", err)
	}
}

// AssertToolNotCalled fails t if the agent called name.
func AssertToolNotCalled(t testing.TB, res *agentkit.Result, name string) {
	t.Helper()
	if res == nil {
		t.Fatal("agenttest: nil result")
		return
	}
	for _, c := range trajectory.Of(res.Messages) {
		if c.Name == name {
			t.Fatalf("agenttest: tool %q was called unexpectedly with %s", name, string(c.Args))
		}
	}
}

// AssertTrajectory checks the agent's tool calls against expected under mode.
func AssertTrajectory(t testing.TB, res *agentkit.Result, mode trajectory.Mode, expected ...trajectory.Call) {
	t.Helper()
	if res == nil {
		t.Fatal("agenttest: nil result")
		return
	}
	if err := trajectory.Match(trajectory.Of(res.Messages), expected, mode); err != nil {
		t.Fatalf("agenttest: %v", err)
	}
}

// AssertInterrupted fails t if res is not paused for human input, or if
// any listed tool name is missing from the pending approval requests.
// It returns the pending approval requests keyed by interrupt id.
func AssertInterrupted(t testing.TB, res *agentkit.Result, wantTools ...string) map[string]agentkit.ApprovalRequest {
	t.Helper()
	if res == nil || !res.Interrupted() {
		t.Fatal("agenttest: expected run to be interrupted, but it finished")
		return nil
	}
	reqs := agentkit.Requests(res)
	if len(wantTools) == 0 {
		return reqs
	}
	got := make([]string, 0, len(reqs))
	for _, r := range reqs {
		got = append(got, r.Tool)
	}
	for _, want := range wantTools {
		if !slices.Contains(got, want) {
			t.Fatalf("agenttest: pending approvals %v do not include %q", got, want)
		}
	}
	return reqs
}

// AssertNotInterrupted fails t if res is paused waiting for an interrupt.
func AssertNotInterrupted(t testing.TB, res *agentkit.Result) {
	t.Helper()
	if res == nil {
		t.Fatal("agenttest: nil result")
		return
	}
	if res.Interrupted() {
		t.Fatalf("agenttest: expected completed run, got %d pending interrupt(s)", len(res.Interrupts))
	}
}

// CountTool wraps inner and counts every Execute invocation, useful for
// asserting durability guarantees (e.g. a finished tool never runs twice
// across approval pauses or crash recovery).
func CountTool(inner tool.Tool) (tool.Tool, *atomic.Int32) {
	var n atomic.Int32
	wrapped := tool.Func(inner.Spec(), func(ctx context.Context, c tool.Call) (tool.Result, error) {
		n.Add(1)
		return inner.Execute(ctx, c)
	})
	return wrapped, &n
}

// FailOnceTool wraps inner so its first call fails with err and subsequent
// calls delegate to inner, useful for testing retry and recovery behaviour.
func FailOnceTool(inner tool.Tool, err error) (tool.Tool, *atomic.Int32) {
	var n atomic.Int32
	wrapped := tool.Func(inner.Spec(), func(ctx context.Context, c tool.Call) (tool.Result, error) {
		if n.Add(1) == 1 {
			return tool.Result{}, err
		}
		return inner.Execute(ctx, c)
	})
	return wrapped, &n
}
