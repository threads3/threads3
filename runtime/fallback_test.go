package runtime_test

import (
	"context"
	"encoding/json"
	"io"
	"testing"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
	"github.com/threads3/framework/store"
)

// a model whose every Stream call fails
type failModel struct {
	info model.Info
	err  error
	caps model.Capabilities
}

func (f *failModel) Info() model.Info                 { return f.info }
func (f *failModel) Capabilities() model.Capabilities { return f.caps }
func (f *failModel) Stream(_ context.Context, _ *model.Request) (model.Stream, error) {
	return nil, f.err
}

// a model that streams one delta then fails — mid-stream failure
type midFailModel struct {
	info model.Info
	err  error
}

func (m *midFailModel) Info() model.Info { return m.info }
func (m *midFailModel) Capabilities() model.Capabilities {
	return model.Capabilities{Tools: true, Images: true, MaxContext: 1 << 20}
}
func (m *midFailModel) Stream(_ context.Context, _ *model.Request) (model.Stream, error) {
	return &scriptStream{events: []model.StreamEvent{
		{Type: "text_delta", Delta: "partial"},
	}, err: m.err}, nil
}

type scriptStream struct {
	events []model.StreamEvent
	err    error
	i      int
}

func (s *scriptStream) Recv() (model.StreamEvent, error) {
	if s.i < len(s.events) {
		ev := s.events[s.i]
		s.i++
		return ev, nil
	}
	if s.err != nil {
		err := s.err
		s.err = nil
		return model.StreamEvent{}, err
	}
	return model.StreamEvent{}, io.EOF
}
func (s *scriptStream) Close() error { return nil }

func TestFallbackOnRetryableError(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st,
		&failModel{info: model.Info{Provider: "openrouter", Model: "bad"}, err: schema.Errorf(schema.CodeRateLimited, "rate limited"), caps: model.Capabilities{Tools: true, MaxContext: 1 << 20}},
		regWith(t))
	e.SetModel("good", fake.New(fake.Config{Info: model.Info{Provider: "openrouter", Model: "good"}, Steps: []fake.Step{{Message: textMsg("fallback-answer")}}}))
	def := autoDef()
	def.Model = "" // default = bad
	def.FallbackModels = []string{"good"}
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	if err != nil {
		t.Fatal(err)
	}
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if v.Result != "fallback-answer" {
		t.Fatalf("result %q", v.Result)
	}
	// events: model.fallback + message.completed names the fallback
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 500)
	var sawFb, sawCompleted bool
	for _, ev := range evs {
		var d map[string]any
		_ = json.Unmarshal(ev.Data, &d)
		if ev.Type == schema.EventModelFallback {
			sawFb = true
			if d["to"] != "good" || d["from"] == "good" {
				t.Fatalf("fallback event: %+v", d)
			}
		}
		if ev.Type == schema.EventMessageCompleted {
			sawCompleted = true
			if d["model"] != "openrouter/good" || d["fallback_from"] == "" || d["fallback_reason"] == "" {
				t.Fatalf("completed: %+v", d)
			}
		}
	}
	if !sawFb || !sawCompleted {
		t.Fatalf("events fb=%v completed=%v", sawFb, sawCompleted)
	}
}

func TestNoFallbackMidStream(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st,
		&midFailModel{info: model.Info{Provider: "openrouter", Model: "mid"}, err: schema.Errorf(schema.CodeRateLimited, "mid-stream")},
		regWith(t))
	e.SetModel("good", fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("fallback")}}}))
	def := autoDef()
	def.FallbackModels = []string{"good"}
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	// mid-stream failure → the run fails, fallback not used
	v := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if v.Error == nil {
		t.Fatal("expected failure")
	}
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 500)
	for _, ev := range evs {
		if ev.Type == schema.EventModelFallback {
			t.Fatal("should not fall back mid-stream")
		}
	}
}

func TestNoFallbackOnAuth(t *testing.T) {
	st := testStore(t)
	e := newEngine(t, st,
		&failModel{info: model.Info{Provider: "x", Model: "bad"}, err: schema.Errorf(schema.CodeInvalidInput, "unauthorized"), caps: model.Capabilities{MaxContext: 1 << 20}},
		regWith(t))
	e.SetModel("good", fake.New(fake.Config{Steps: []fake.Step{{Message: textMsg("fallback")}}}))
	def := autoDef()
	def.FallbackModels = []string{"good"}
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("hi")})
	v := mustTerminal(t, e, ref.RunID, store.RunFailed)
	if v.Error == nil || v.Error.Code != schema.CodeInvalidInput {
		t.Fatalf("expected auth failure: %+v", v.Error)
	}
}

// A graph model node falls back like an agent turn: a candidate whose
// context is too small is skipped, and usage is attributed to the model
// that actually answered.
func TestGraphModelNodeFallback(t *testing.T) {
	g := graph.New("m", "1").State("input", "").State("out", "").
		Model("ask", "answer {{input}}", "out", nil).StartFrom("ask").OutputKey("out").Build()
	e := graphEngine(t, testStore(t),
		&failModel{info: model.Info{Provider: "x", Model: "bad"}, err: schema.Errorf(schema.CodeRateLimited, "429"), caps: model.Capabilities{MaxContext: 1 << 20}},
		regWith(t), map[string]graph.Graph{"m": g}, nil, nil)
	tiny := fake.New(fake.Config{Info: model.Info{Provider: "x", Model: "tiny"}, Capabilities: model.Capabilities{MaxContext: 1},
		Steps: []fake.Step{{Message: textMsg("should-not-answer")}}})
	e.SetModel("tiny", tiny)
	e.SetModel("good", fake.New(fake.Config{Info: model.Info{Provider: "x", Model: "good"}, Steps: []fake.Step{{Message: textMsg("from-good")}}}))
	def := graphDef("m")
	def.FallbackModels = []string{"tiny", "good"}
	ref := submitGraph(t, e, def, "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if out := string(stateVal(t, v, "out")); out != `"from-good"` || len(tiny.Requests()) != 0 {
		t.Fatalf("out=%s tiny calls=%d", out, len(tiny.Requests()))
	}
	mans, err := e.Manifests(context.Background(), ref.RunID)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range mans {
		if m.Kind == "graph" && m.Model != "x/good" {
			t.Fatalf("graph usage attributed to %q", m.Model)
		}
	}
}

func TestFallbackCapabilityGap(t *testing.T) {
	st := testStore(t)
	// fallback with no vision support is skipped on an image request
	e := newEngine(t, st,
		&failModel{info: model.Info{Provider: "x", Model: "bad"}, err: schema.Errorf(schema.CodeRateLimited, "429"), caps: model.Capabilities{Images: true, MaxContext: 1 << 20}},
		regWith(t))
	novision := fake.New(fake.Config{Info: model.Info{Provider: "x", Model: "novision"}, Steps: []fake.Step{{Message: textMsg("should-not-answer")}}})
	e.SetModel("novision", novision)
	withvision := fake.New(fake.Config{Info: model.Info{Provider: "x", Model: "vision"}, Capabilities: model.Capabilities{Images: true, MaxContext: 1 << 20}, Steps: []fake.Step{{Message: textMsg("vision-answer")}}})
	e.SetModel("vision", withvision)
	def := autoDef()
	def.FallbackModels = []string{"novision", "vision"}
	img := []schema.Block{{Type: schema.BlockImage}}
	ref, _ := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: img})
	v := mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	if v.Result != "vision-answer" {
		t.Fatalf("result %q — novision should be skipped", v.Result)
	}
}

// A graph model node calls through the same chain as agent turns: a
// retryable failure is retried on the same model before any fallback, and
// moving to a fallback is recorded as model.fallback.
func TestGraphModelNodeRetriesThenFallsBack(t *testing.T) {
	g := graph.New("m", "1").State("input", "").State("out", "").
		Model("ask", "answer {{input}}", "out", nil).StartFrom("ask").OutputKey("out").Build()
	flaky := fake.New(fake.Config{Info: model.Info{Provider: "x", Model: "flaky"}, Steps: []fake.Step{
		{Err: schema.Errorf(schema.CodeRateLimited, "429")}, {Message: textMsg("after-retry")}}})
	e := graphEngine(t, testStore(t), flaky, regWith(t), map[string]graph.Graph{"m": g}, nil, nil)
	ref := submitGraph(t, e, graphDef("m"), "hi")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if out := string(stateVal(t, v, "out")); out != `"after-retry"` {
		t.Fatalf("out=%s", out)
	}

	down := &failModel{info: model.Info{Provider: "x", Model: "down"}, err: schema.Errorf(schema.CodeRateLimited, "429"), caps: model.Capabilities{MaxContext: 1 << 20}}
	e2 := graphEngine(t, testStore(t), down, regWith(t), map[string]graph.Graph{"m": g}, nil, nil)
	e2.SetModel("good", fake.New(fake.Config{Info: model.Info{Provider: "x", Model: "good"}, Steps: []fake.Step{{Message: textMsg("from-good")}}}))
	def := graphDef("m")
	def.FallbackModels = []string{"good"}
	ref = submitGraph(t, e2, def, "hi")
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	evs, _ := e2.ReadEvents(context.Background(), ref.RunID, 0, 500)
	saw := false
	for _, ev := range evs {
		if ev.Type == schema.EventModelFallback {
			var d map[string]any
			_ = json.Unmarshal(ev.Data, &d)
			saw = d["from"] == "fake" && d["to"] == "good"
		}
	}
	if !saw {
		t.Fatal("no model.fallback event for the graph node")
	}
}
