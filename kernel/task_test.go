package kernel_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/threads3/threads3/kernel"
)

func TestRunTaskPausesAndResumes(t *testing.T) {
	ctx := context.Background()
	ch := kernel.NewChannel[string]("answer")
	node := func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
		first, err := kernel.InterruptAs[string](ctx, "first?")
		if err != nil {
			return nil, err
		}
		second, err := kernel.InterruptForAs[string](ctx, "k", "second?")
		if err != nil {
			return nil, err
		}
		return kernel.Update(ch.Set(first + "+" + second)), nil
	}
	env := kernel.TaskEnv{Info: kernel.TaskInfo{ThreadID: "t", TaskID: "1:n:0", Node: "n"}}
	out, err := kernel.RunTask(ctx, env, node, kernel.State{})
	if err != nil || out.Interrupt == nil || out.Interrupt.Index != 0 || string(out.Interrupt.Value) != `"first?"` {
		t.Fatalf("first run: %+v %v", out, err)
	}
	env.Resumes = []json.RawMessage{json.RawMessage(`"a"`)}
	out, err = kernel.RunTask(ctx, env, node, kernel.State{})
	if err != nil || out.Interrupt == nil || out.Interrupt.Key != "k" {
		t.Fatalf("second run: %+v %v", out, err)
	}
	env.Keyed = map[string]json.RawMessage{"k": json.RawMessage(`"b"`)}
	out, err = kernel.RunTask(ctx, env, node, kernel.State{})
	if err != nil || out.Command == nil {
		t.Fatalf("third run: %+v %v", out, err)
	}
	s, err := kernel.State{}.Apply([]kernel.ChannelDef{ch}, out.Command.Update...)
	if err != nil || ch.Get(s) != "a+b" {
		t.Fatalf("applied %q %v", ch.Get(s), err)
	}
}

func TestRunTaskJournalEffectsAndRuntime(t *testing.T) {
	ctx := context.Background()
	recorded := map[string]json.RawMessage{}
	var began, abandoned int
	var events []kernel.Event
	calls := 0
	env := kernel.TaskEnv{
		Info:    kernel.TaskInfo{ThreadID: "t", TaskID: "x", Node: "n"},
		Context: "user-1",
		Record:  func(k string, v json.RawMessage) error { recorded[k] = v; return nil },
		Begin:   func(json.RawMessage) error { began++; return nil },
		Abandon: func() error { abandoned++; return nil },
		Emit:    func(ev kernel.Event) { events = append(events, ev) },
	}
	fail := true
	node := func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
		if v, _ := kernel.ContextAs[string](ctx); v != "user-1" {
			return nil, errors.New("no runtime context")
		}
		if info, ok := kernel.Info(ctx); !ok || info.TaskID != "x" {
			return nil, errors.New("no task info")
		}
		kernel.Emit(ctx, map[string]int{"n": 1})
		if _, err := kernel.Journal(ctx, "step", func() (json.RawMessage, error) { calls++; return json.RawMessage(`1`), nil }); err != nil {
			return nil, err
		}
		if _, err := kernel.BeginEffect(ctx, "mail"); err != nil {
			return nil, err
		}
		if fail {
			return nil, errors.New("smtp down")
		}
		return nil, nil
	}
	_, err := kernel.RunTask(ctx, env, node, kernel.State{})
	var ne *kernel.NodeError
	if !errors.As(err, &ne) || began != 1 || abandoned != 1 || len(events) != 1 || string(recorded["step"]) != "1" {
		t.Fatalf("failed run: %v began %d abandoned %d events %d journal %v", err, began, abandoned, len(events), recorded)
	}
	// the next attempt answers the journaled step from the record
	env.Journal, fail = recorded, false
	if _, err := kernel.RunTask(ctx, env, node, kernel.State{}); err != nil || calls != 1 {
		t.Fatalf("second run: %v (journal calls %d)", err, calls)
	}
	// an applied verdict skips the effect
	env.Reconcile = &kernel.Reconcile{Applied: true}
	before := began
	if _, err := kernel.RunTask(ctx, env, node, kernel.State{}); err != nil || began != before {
		t.Fatalf("reconciled run: %v began %d→%d", err, before, began)
	}
}

func TestRunTaskFailures(t *testing.T) {
	ctx := context.Background()
	env := kernel.TaskEnv{Info: kernel.TaskInfo{Node: "n"}}
	_, err := kernel.RunTask(ctx, env, func(context.Context, kernel.State) (*kernel.Command, error) { panic("boom") }, kernel.State{})
	var ne *kernel.NodeError
	if !errors.As(err, &ne) || ne.Node != "n" {
		t.Fatalf("panic: %v", err)
	}
	_, err = kernel.RunTask(ctx, env, func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
		kernel.OnCommit(ctx, func(context.Context, any) error { return nil })
		return nil, nil
	}, kernel.State{})
	if !errors.Is(err, kernel.ErrNoCommitter) {
		t.Fatalf("OnCommit: %v", err)
	}
	_, err = kernel.RunTask(ctx, env, func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
		_, err := kernel.Journal(ctx, "k", func() (json.RawMessage, error) { return nil, nil })
		return nil, err
	}, kernel.State{})
	if err == nil {
		t.Fatal("Journal without Record succeeded")
	}
}

func TestStateApply(t *testing.T) {
	last := kernel.NewChannel[int]("last")
	sum := kernel.NewReducedChannel("sum", kernel.Sum[int])
	defs := []kernel.ChannelDef{last, sum}
	s, err := kernel.State{}.Apply(defs, sum.Set(2), sum.Set(3), last.Set(7))
	if err != nil || sum.Get(s) != 5 || last.Get(s) != 7 {
		t.Fatalf("apply: %v %d %d", err, sum.Get(s), last.Get(s))
	}
	if _, err := s.Apply(defs, last.Set(1), last.Set(2)); !errors.Is(err, kernel.ErrInvalidUpdate) {
		t.Fatalf("two last-value writes: %v", err)
	}
	if _, err := s.Apply(defs, kernel.NewChannel[int]("nope").Set(1)); !errors.Is(err, kernel.ErrInvalidUpdate) {
		t.Fatalf("unknown channel: %v", err)
	}
	if s2, _ := s.Apply(defs, sum.Set(1)); sum.Get(s) != 5 || sum.Get(s2) != 6 {
		t.Fatal("Apply changed its receiver")
	}
}

func TestInputAccessors(t *testing.T) {
	ch := kernel.NewChannel[int]("x")
	if ws := kernel.Values(ch.Set(1)).Writes(); len(ws) != 1 {
		t.Fatalf("writes %v", ws)
	}
	if v, ok := kernel.Resume("yes").Resumed(); !ok || string(v) != `"yes"` {
		t.Fatalf("resume %s %v", v, ok)
	}
	if m := kernel.ResumeEach(map[string]any{"a": 1}).ResumedEach(); string(m["a"]) != "1" {
		t.Fatalf("resume each %v", m)
	}
	var in *kernel.Input
	if !in.IsContinue() || in.Writes() != nil || in.Err() != nil {
		t.Fatal("nil input")
	}
	if kernel.Resume(func() {}).Err() == nil {
		t.Fatal("unencodable resume has no error")
	}
}
