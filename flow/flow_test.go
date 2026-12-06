package flow_test

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/flow"
	"github.com/threads3/threads3/log"
)

type research struct {
	Topics  []string          `json:"topics"`
	Topic   string            `json:"topic"`
	Notes   []string          `json:"notes" reduce:"append"`
	Score   float64           `json:"score" reduce:"sum"`
	Sources map[string]string `json:"sources" reduce:"merge"`
	Done    *bool             `json:"done,omitempty"`
}

func TestStateGraphStructState(t *testing.T) {
	g := flow.NewStateGraph[research]().
		AddNode("plan", func(_ context.Context, s research) (research, error) {
			return research{Notes: []string{"plan " + s.Topic}}, nil
		}).
		AddNode("dig", func(_ context.Context, s research) (research, error) {
			return research{Notes: []string{"dig " + s.Topic}, Score: 0.5, Sources: map[string]string{s.Topic: "url/" + s.Topic}}, nil
		}).
		AddNode("finish", func(_ context.Context, s research) (research, error) {
			done := false
			return research{Done: &done}, nil
		}).
		AddEdge(flow.START, "plan").
		AddSendEdges("plan", func(s research) iter.Seq2[string, research] {
			return func(yield func(string, research) bool) {
				for _, tp := range s.Topics {
					if !yield("dig", research{Topic: tp}) {
						return
					}
				}
			}
		}).
		AddConditionalEdges("dig", func(s research) string {
			if s.Score >= 1 {
				return "finish"
			}
			return flow.END
		}, "finish", flow.END)
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	s, pending, err := r.Run(context.Background(), log.NewMemory(), "t", r.Input(research{Topic: "go", Topics: []string{"a", "b"}}))
	if err != nil || len(pending) != 0 {
		t.Fatal(err, pending)
	}
	if !slices.Equal(s.Notes, []string{"plan go", "dig a", "dig b"}) || s.Score != 1 || len(s.Sources) != 2 || s.Done == nil || *s.Done {
		t.Fatalf("state = %+v", s)
	}
	if s.Topic != "go" {
		t.Fatalf("send overlay leaked: %q", s.Topic)
	}
}

type requiredInputState struct {
	Value string `json:"value"`
}

func (s *requiredInputState) UnmarshalJSON(raw []byte) error {
	type wire requiredInputState
	var v wire
	if err := json.Unmarshal(raw, &v); err != nil {
		return err
	}
	if v.Value == "" {
		return errors.New("value is required")
	}
	*s = requiredInputState(v)
	return nil
}

type approvalState struct {
	Value    string `json:"value"`
	Approved bool   `json:"approved"`
}

func TestInterruptResumeReplaysNodeOnce(t *testing.T) {
	var starts atomic.Int32
	g := flow.NewStateGraph[approvalState]().
		AddNode("approve", func(ctx context.Context, s approvalState) (approvalState, error) {
			starts.Add(1)
			answer, err := flow.InterruptAs[bool](ctx, "approval", map[string]any{"value": s.Value})
			if err != nil {
				return approvalState{}, err
			}
			return approvalState{Approved: answer}, nil
		}).
		AddEdge(flow.START, "approve")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	res, err := r.Invoke(context.Background(), st, "t", r.Input(approvalState{Value: "x"}))
	if err != nil || res.Status != durable.StatusPaused || len(res.Pending) != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	if err := flow.Resume(context.Background(), st, "t", "approval", true); err != nil {
		t.Fatal(err)
	}
	res, err = r.Invoke(context.Background(), st, "t", nil)
	if err != nil || res.Status != durable.StatusDone || !res.Out.Approved {
		t.Fatalf("%+v %v", res, err)
	}
	if starts.Load() != 2 {
		t.Fatalf("node starts = %d", starts.Load())
	}
}

func TestInputConflictRejected(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	g := flow.NewStateGraph[state]().AddNode("done", func(context.Context, state) (state, error) { return state{}, nil }).AddEdge(flow.START, "done")
	r, _ := g.Compile()
	st := log.NewMemory()
	if _, err := r.Invoke(context.Background(), st, "t", r.Input(state{Value: "one"})); err != nil {
		t.Fatal(err)
	}
	_, err := r.Invoke(context.Background(), st, "t", r.Input(state{Value: "two"}))
	if !errors.Is(err, flow.ErrInputConflict) {
		t.Fatalf("err = %v", err)
	}
}

func TestInvalidInputDoesNotPoisonThread(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	g := flow.NewStateGraph[state]().AddNode("done", func(context.Context, state) (state, error) { return state{}, nil }).AddEdge(flow.START, "done")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		write flow.Write
	}{
		{"wrong type", flow.Write{Channel: "value", Value: json.RawMessage("1")}},
		{"unknown channel", flow.Write{Channel: "missing", Value: json.RawMessage("1")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := log.NewMemory()
			if _, err := r.Invoke(context.Background(), st, "t", flow.Values(tc.write)); err == nil {
				t.Fatal("invalid input succeeded")
			}
			res, err := r.Invoke(context.Background(), st, "t", flow.Values(flow.Field("value", "fixed")))
			if err != nil || res.Status != durable.StatusDone || res.Out.Value != "fixed" {
				t.Fatalf("corrected input = %+v %v", res, err)
			}
		})
	}
}

func TestRejectedEmptyInputAllowsCorrection(t *testing.T) {
	g := flow.NewStateGraph[requiredInputState]().AddNode("done", func(context.Context, requiredInputState) (requiredInputState, error) {
		return requiredInputState{}, nil
	}).AddEdge(flow.START, "done")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	if _, err := r.Invoke(context.Background(), st, "t", nil); err == nil {
		t.Fatal("empty input succeeded")
	}
	res, err := r.Invoke(context.Background(), st, "t", flow.Values(flow.Field("value", "fixed")))
	if err != nil || res.Status != durable.StatusDone || res.Out.Value != "fixed" {
		t.Fatalf("corrected input = %+v %v", res, err)
	}
}

func TestUnreducedDoubleWriteRejected(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	g := flow.NewStateGraph[state]().
		AddCommandNode("a", func(context.Context, state) (*flow.Command, error) {
			return flow.Update(flow.Field("value", "a")), nil
		}).
		AddCommandNode("b", func(context.Context, state) (*flow.Command, error) {
			return flow.Update(flow.Field("value", "b")), nil
		}).
		AddEdge(flow.START, "a").AddEdge(flow.START, "b")
	r, _ := g.Compile()
	_, err := r.Invoke(context.Background(), log.NewMemory(), "t", nil)
	if !errors.Is(err, flow.ErrInvalidUpdate) {
		t.Fatalf("err = %v", err)
	}
}

func TestFormattedSendPayloadReplaysSameTask(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	g := flow.NewStateGraph[state]().
		AddCommandNode("fan", func(context.Context, state) (*flow.Command, error) {
			return &flow.Command{Send: []flow.Send{{
				Node:   "work",
				Update: []flow.Write{{Channel: "value", Value: json.RawMessage(" \n\t\"x\" ")}},
			}}}, nil
		}).
		AddNode("work", func(_ context.Context, s state) (state, error) {
			if s.Value != "x" {
				return state{}, errors.New("send overlay did not decode")
			}
			return state{}, nil
		}).
		AddEdge(flow.START, "fan")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	for i := 0; i < 2; i++ {
		res, err := r.Invoke(context.Background(), st, "send-format", nil)
		if err != nil || res.Status != durable.StatusDone {
			t.Fatalf("run %d = %+v %v", i, res, err)
		}
	}
}

func TestDurableContextEffectReplaysExactlyOnce(t *testing.T) {
	calls := 0
	g := flow.NewStateGraph[research]().AddNode("charge", func(ctx context.Context, s research) (research, error) {
		dc, ok := flow.DurableContext(ctx)
		if !ok {
			return research{}, errors.New("missing durable context")
		}
		if _, err := durable.Effect(dc, "charge", "order-1", func(context.Context) (string, error) {
			calls++
			return "receipt", nil
		}); err != nil {
			return research{}, err
		}
		if _, err := flow.Interrupt(ctx, "approve", "continue?"); err != nil {
			return research{}, err
		}
		return research{Notes: []string{"charged"}}, nil
	}).AddEdge(flow.START, "charge")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	res, err := r.Invoke(context.Background(), st, "fx", r.Input(research{}))
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first = %+v %v", res, err)
	}
	if calls != 1 {
		t.Fatalf("calls after first run = %d", calls)
	}
	if err := flow.Resume(context.Background(), st, "fx", "approve", true); err != nil {
		t.Fatal(err)
	}
	res, err = r.Invoke(context.Background(), st, "fx", nil)
	if err != nil || res.Status != durable.StatusDone {
		t.Fatalf("second = %+v %v", res, err)
	}
	if calls != 1 || len(res.Out.Notes) != 1 || res.Out.Notes[0] != "charged" {
		t.Fatalf("calls=%d out=%+v", calls, res.Out)
	}
	h, err := st.Open(context.Background(), "fx", log.ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	entries, err := log.All(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	nested := false
	var keys []string
	for _, e := range entries {
		if log.Effect.Is(e) {
			if ed, err := log.Effect.Decode(e); err == nil && strings.Contains(ed.Key, "/run#1/charge#") {
				nested = true
			}
		}
	}
	if !nested {
		t.Fatalf("effect key is not nested beneath the node step: %q", keys)
	}
}

func TestSameInputReplaysWithoutRunningNodes(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	var runs atomic.Int32
	g := flow.NewStateGraph[state]().AddNode("work", func(context.Context, state) (state, error) {
		runs.Add(1)
		return state{}, nil
	}).AddEdge(flow.START, "work")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	st := log.NewMemory()
	in := r.Input(state{Value: "same"})
	for i := 0; i < 2; i++ {
		res, err := r.Invoke(context.Background(), st, "idem", in)
		if err != nil || res.Status != durable.StatusDone {
			t.Fatalf("run %d = %+v %v", i, res, err)
		}
	}
	if runs.Load() != 1 {
		t.Fatalf("node runs = %d", runs.Load())
	}
}

func TestRecursionLimit(t *testing.T) {
	type state struct {
		N int `json:"n" reduce:"sum"`
	}
	g := flow.NewStateGraph[state]().AddNode("loop", func(context.Context, state) (state, error) {
		return state{N: 1}, nil
	}).AddEdge(flow.START, "loop").AddEdge("loop", "loop")
	r, err := g.Compile(flow.WithRecursionLimit(3))
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.Invoke(context.Background(), log.NewMemory(), "loop", nil)
	if !errors.Is(err, flow.ErrRecursionLimit) {
		t.Fatalf("err = %v", err)
	}
}

func TestCompileValidation(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	if _, err := flow.NewStateGraph[state]().Compile(); !errors.Is(err, flow.ErrInvalidGraph) {
		t.Fatalf("missing START err = %v", err)
	}
	g := flow.NewStateGraph[state]().AddNode("a", func(context.Context, state) (state, error) { return state{}, nil }).AddEdge(flow.START, "missing")
	if _, err := g.Compile(); !errors.Is(err, flow.ErrInvalidGraph) {
		t.Fatalf("missing target err = %v", err)
	}
	type bad struct {
		Value string `json:"value" reduce:"append"`
	}
	if _, err := flow.NewStateGraph[bad]().AddEdge(flow.START, flow.END).Compile(); !errors.Is(err, flow.ErrInvalidGraph) {
		t.Fatalf("bad reducer err = %v", err)
	}
}

func TestRetryPolicyInsideNodeStep(t *testing.T) {
	type state struct {
		OK bool `json:"ok"`
	}
	var calls atomic.Int32
	g := flow.NewStateGraph[state]().AddNode("flaky", func(context.Context, state) (state, error) {
		if calls.Add(1) == 1 {
			return state{}, errors.New("try again")
		}
		return state{OK: true}, nil
	}, flow.WithRetry(flow.RetryPolicy{MaxAttempts: 2, InitialInterval: 1})).AddEdge(flow.START, "flaky")
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.Invoke(context.Background(), log.NewMemory(), "retry", nil)
	if err != nil || !res.Out.OK || calls.Load() != 2 {
		t.Fatalf("res=%+v calls=%d err=%v", res, calls.Load(), err)
	}
}

func TestJSONLRestartRecoversFlow(t *testing.T) {
	type state struct {
		Value string `json:"value"`
		Done  bool   `json:"done"`
	}
	var runs atomic.Int32
	build := func() *flow.Runnable[state] {
		g := flow.NewStateGraph[state]().AddNode("work", func(ctx context.Context, s state) (state, error) {
			runs.Add(1)
			if _, err := flow.Interrupt(ctx, "gate", s.Value); err != nil {
				return state{}, err
			}
			return state{Done: true}, nil
		}).AddEdge(flow.START, "work")
		r, err := g.Compile()
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	dir := t.TempDir()
	r := build()
	res, err := r.Invoke(context.Background(), log.NewJSONL(dir), "thread", r.Input(state{Value: "x"}))
	if err != nil || res.Status != durable.StatusPaused {
		t.Fatalf("first = %+v %v", res, err)
	}

	// A new store instance simulates a process restart: every step, await
	// and input value must come back from the JSONL records.
	st2 := log.NewJSONL(dir)
	if err := flow.Resume(context.Background(), st2, "thread", "gate", true); err != nil {
		t.Fatal(err)
	}
	r2 := build()
	res, err = r2.Invoke(context.Background(), st2, "thread", nil)
	if err != nil || res.Status != durable.StatusDone || !res.Out.Done || res.Out.Value != "x" {
		t.Fatalf("second = %+v %v", res, err)
	}
	if runs.Load() != 2 {
		t.Fatalf("node starts = %d (first attempt plus post-resume replay)", runs.Load())
	}
}

type flowCallbackRecorder struct{ events []string }

func (h *flowCallbackRecorder) OnStart(ctx context.Context, info durable.RunInfo, input any) context.Context {
	h.events = append(h.events, "start:"+string(info.Kind)+":"+info.Name)
	return ctx
}
func (h *flowCallbackRecorder) OnEnd(ctx context.Context, info durable.RunInfo, output any) {
	h.events = append(h.events, "end:"+string(info.Kind)+":"+info.Name)
}
func (h *flowCallbackRecorder) OnError(ctx context.Context, info durable.RunInfo, err error) {
	h.events = append(h.events, "error:"+string(info.Kind)+":"+info.Name)
}
func (h *flowCallbackRecorder) OnStream(ctx context.Context, info durable.RunInfo, chunk any) {}

func TestFlowNodeCallbacksAreDurableScoped(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	g := flow.NewStateGraph[state]().AddNode("work", func(context.Context, state) (state, error) { return state{Value: "done"}, nil }).AddEdge(flow.START, "work").AddEdge("work", flow.END)
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	h := &flowCallbackRecorder{}
	_, pending, err := r.Run(context.Background(), log.NewMemory(), "flow-cb", r.Input(state{}), durable.WithCallbacks(h))
	if err != nil || len(pending) != 0 {
		t.Fatal(err, pending)
	}
	var nodeStart, nodeEnd, stepStart bool
	for _, e := range h.events {
		if e == "start:flow_node:work" {
			nodeStart = true
		}
		if e == "end:flow_node:work" {
			nodeEnd = true
		}
		if strings.HasPrefix(e, "start:step:") {
			stepStart = true
		}
	}
	if !nodeStart || !nodeEnd || !stepStart {
		t.Fatalf("events %v", h.events)
	}
}

func TestInterruptedFlowNodeClosesCallbackObservation(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	g := flow.NewStateGraph[state]().AddNode("work", func(ctx context.Context, s state) (state, error) {
		answer, err := flow.InterruptAs[bool](ctx, "approval", nil)
		if err != nil || !answer {
			return state{}, err
		}
		return s, nil
	}).AddEdge(flow.START, "work").AddEdge("work", flow.END)
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	h := &flowCallbackRecorder{}
	_, pending, err := r.Run(context.Background(), log.NewMemory(), "flow-cb-pause", r.Input(state{}), durable.WithCallbacks(h))
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("pending %+v", pending)
	}
	found := false
	for _, e := range h.events {
		if e == "error:flow_node:work" {
			found = true
		}
	}
	if !found {
		t.Fatalf("events %v", h.events)
	}
}
