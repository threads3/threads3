package kernel_test

import (
	"context"
	"errors"
	"iter"
	"slices"
	"testing"

	"github.com/threads3/framework/kernel"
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
	g := kernel.NewStateGraph[research]().
		AddNode("plan", func(_ context.Context, s research) (research, error) {
			return research{Notes: []string{"plan " + s.Topic}}, nil
		}).
		AddNode("dig", func(_ context.Context, s research) (research, error) {
			return research{Notes: []string{"dig " + s.Topic}, Score: 0.5, Sources: map[string]string{s.Topic: "url/" + s.Topic}}, nil
		}).
		AddNode("finish", func(_ context.Context, s research) (research, error) {
			done := false // a zero value written through a pointer field
			return research{Done: &done}, nil
		}).
		AddEdge(kernel.START, "plan").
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
			return kernel.END
		}, "finish", kernel.END)
	r, err := g.Compile()
	if err != nil {
		t.Fatal(err)
	}
	s, pending, err := r.Run(context.Background(), kernel.Thread("t"), r.Input(research{Topic: "go", Topics: []string{"a", "b"}}))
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

func TestStateGraphRejectsBadReducer(t *testing.T) {
	type bad struct {
		N string `json:"n" reduce:"sum"`
	}
	g := kernel.NewStateGraph[bad]().AddNode("a", func(context.Context, bad) (bad, error) { return bad{}, nil }).AddEdge(kernel.START, "a")
	if _, err := g.Compile(); !errors.Is(err, kernel.ErrInvalidGraph) {
		t.Fatalf("err = %v", err)
	}
	if _, err := kernel.NewStateGraph[int]().Compile(); err == nil {
		t.Fatal("non-struct state accepted")
	}
}

func TestEventsIterator(t *testing.T) {
	g := kernel.New(log).AddNode("a", node("a")).AddNode("b", node("b")).
		AddEdge(kernel.START, "a").AddEdge("a", "b")
	r, _ := g.Compile()
	var nodes []string
	for ev, err := range r.Events(ctx, kernel.Thread("t"), kernel.Values()) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == kernel.EventUpdates {
			nodes = append(nodes, ev.Node)
		}
	}
	if !slices.Equal(nodes, []string{"a", "b"}) {
		t.Fatalf("nodes = %v", nodes)
	}
	// Breaking out stops the run (the producer may be a few steps ahead of
	// the consumer); continuing the thread finishes it exactly once.
	for ev := range r.Events(ctx, kernel.Thread("u"), kernel.Values()) {
		if ev.Kind == kernel.EventUpdates {
			break
		}
	}
	res, err := r.Invoke(ctx, kernel.Thread("u"), nil)
	if err != nil || !slices.Equal(log.Get(res.State), []string{"a", "b"}) {
		t.Fatalf("continued: %v %v", log.Get(res.State), err)
	}
	failing := kernel.New(log).AddNode("x", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, errors.New("bad") }).AddEdge(kernel.START, "x")
	fr, _ := failing.Compile()
	var last error
	for _, err := range fr.Events(ctx, kernel.Thread("f"), kernel.Values()) {
		last = err
	}
	if last == nil {
		t.Fatal("error not yielded")
	}
}

type cents int32

func TestSumAcceptsNamedNumbers(t *testing.T) {
	total := kernel.NewReducedChannel("total", kernel.Sum[cents])
	g := kernel.New(total).
		AddNode("a", func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.Update(total.Set(150)), nil
		}).
		AddNode("b", func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.Update(total.Set(250)), nil
		}).
		AddEdge(kernel.START, "a").AddEdge(kernel.START, "b")
	r, _ := g.Compile()
	res, err := r.Invoke(context.Background(), kernel.Thread("t"), kernel.Values())
	if err != nil || total.Get(res.State) != 400 {
		t.Fatalf("%v %v", total.Get(res.State), err)
	}
}
