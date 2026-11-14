package kernel_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
)

var inner = kernel.NewChannel[string]("inner")

func appendLog(s string) kernel.Node {
	return func(context.Context, kernel.State) (*kernel.Command, error) {
		return kernel.Update(log.Set([]string{s}), last.Set(s)), nil
	}
}

// The subgraph sees the shared channels, and its writes reach the parent
// through the parent's reducers: appended items are not repeated, a
// last-value channel gets the final value, private channels stay inside.
func TestSubgraphSharesChannels(t *testing.T) {
	var sawPre atomic.Bool
	sub := kernel.New(log, last, inner).
		AddNode("a", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			sawPre.Store(slices.Equal(log.Get(s), []string{"pre"}))
			return kernel.Update(log.Set([]string{"a"}), last.Set("a"), inner.Set("private")), nil
		}).
		AddNode("b", appendLog("b")).
		AddEdge(kernel.START, "a").AddEdge("a", "b")
	g := kernel.New(log, last).
		AddNode("pre", appendLog("pre")).
		AddSubgraph("sub", sub).
		AddNode("post", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			return kernel.Update(log.Set([]string{"post after " + last.Get(s)})), nil
		}).
		AddEdge(kernel.START, "pre").AddEdge("pre", "sub").AddEdge("sub", "post")
	res, err := must(t, g).Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil {
		t.Fatal(err)
	}
	if got := log.Get(res.State); !slices.Equal(got, []string{"pre", "a", "b", "post after b"}) || !sawPre.Load() {
		t.Fatalf("log = %v (subgraph saw input: %v)", got, sawPre.Load())
	}
}

// An interrupt inside a subgraph is the parent's: it carries the path,
// Resume answers it, and the subgraph continues where it paused.
func TestSubgraphInterruptResumes(t *testing.T) {
	var asked atomic.Int32
	sub := kernel.New(log).
		AddNode("ask", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			asked.Add(1)
			ok, err := kernel.InterruptAs[bool](ctx, "approve?")
			if err != nil {
				return nil, err
			}
			return kernel.Update(log.Set([]string{"approved=" + map[bool]string{true: "yes", false: "no"}[ok]})), nil
		}).
		AddEdge(kernel.START, "ask")
	g := kernel.New(log, last).AddSubgraph("review", sub).AddNode("done", appendLog("done")).
		AddEdge(kernel.START, "review").AddEdge("review", "done")
	r := must(t, g)
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || len(res.Interrupts) != 1 {
		t.Fatalf("%v %+v", err, res)
	}
	p := res.Interrupts[0]
	if string(p.Value) != `"approve?"` || len(p.Namespace) != 1 || !strings.HasPrefix(p.Namespace[0], "review:") || p.Node != "ask" {
		t.Fatalf("pending = %+v", p)
	}
	if res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.Resume(true)); err != nil || res.Interrupted() {
		t.Fatalf("%v %+v", err, res)
	}
	if got := log.Get(res.State); !slices.Equal(got, []string{"approved=yes", "done"}) {
		t.Fatalf("log = %v", got)
	}
	if asked.Load() != 2 { // first run + the resumed re-run of the paused node only
		t.Fatalf("subgraph node ran %d times", asked.Load())
	}
}

// Several pauses inside a subgraph are answered one by one with
// ResumeEach; two levels of subgraphs nest their paths.
func TestNestedSubgraphParallelInterrupts(t *testing.T) {
	worker := kernel.New(log, last).
		AddNode("ask", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			who := last.Get(s)
			v, err := kernel.InterruptAs[string](ctx, "name for "+who)
			if err != nil {
				return nil, err
			}
			return kernel.Update(log.Set([]string{who + "=" + v})), nil
		}).
		AddSendEdges(kernel.START, func(kernel.State) []kernel.Send {
			return []kernel.Send{{Node: "ask", Update: []kernel.Write{last.Set("x")}}, {Node: "ask", Update: []kernel.Write{last.Set("y")}}}
		})
	middle := kernel.New(log, last).AddSubgraph("worker", worker).AddEdge(kernel.START, "worker")
	g := kernel.New(log, last).AddSubgraph("middle", middle).AddEdge(kernel.START, "middle")
	r := must(t, g)
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || len(res.Interrupts) != 2 {
		t.Fatalf("%v %+v", err, res)
	}
	for _, p := range res.Interrupts {
		if len(p.Namespace) != 2 || !strings.HasPrefix(p.Namespace[0], "middle:") || !strings.HasPrefix(p.Namespace[1], "worker:") {
			t.Fatalf("namespace = %v", p.Namespace)
		}
	}
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Resume("z")); err == nil {
		t.Fatal("a single Resume answered two pauses")
	}
	byValue := map[string]string{}
	for _, p := range res.Interrupts {
		var v string
		_ = json.Unmarshal(p.Value, &v)
		byValue[v] = p.ID
	}
	res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.ResumeEach(map[string]any{byValue["name for x"]: "ann"}))
	if err != nil || len(res.Interrupts) != 1 {
		t.Fatalf("after the first answer: %v %+v", err, res)
	}
	var rest string
	_ = json.Unmarshal(res.Interrupts[0].Value, &rest)
	if rest != "name for y" {
		t.Fatalf("remaining pause = %s", rest)
	}
	if res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.Resume("bob")); err != nil || res.Interrupted() {
		t.Fatalf("%v %+v", err, res)
	}
	got := log.Get(res.State)
	slices.Sort(got)
	if !slices.Equal(got, []string{"x=ann", "y=bob"}) {
		t.Fatalf("log = %v", got)
	}
}

// A subgraph node's Command.ToParent ends the subgraph and routes the
// parent to a sibling with writes (supervisor handoff); the subgraph's
// earlier writes reach the parent first.
func TestSubgraphHandoffToParent(t *testing.T) {
	var afterRan atomic.Bool
	agent := kernel.New(log, last).
		AddNode("work", appendLog("researched")).
		AddNode("handoff", func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.GotoParent("writer", log.Set([]string{"handoff"}), last.Set("to writer")), nil
		}).
		AddNode("after", func(context.Context, kernel.State) (*kernel.Command, error) {
			afterRan.Store(true)
			return nil, nil
		}).
		AddEdge(kernel.START, "work").AddEdge("work", "handoff").AddEdge("handoff", "after")
	g := kernel.New(log, last).
		AddSubgraph("researcher", agent).
		AddNode("writer", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			return kernel.Update(log.Set([]string{"writer got " + last.Get(s)})), nil
		}).
		AddNode("glue", appendLog("glue")).
		AddEdge(kernel.START, "researcher").AddEdge("researcher", "glue").AddEdge("writer", kernel.END)
	res, err := must(t, g).Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil {
		t.Fatal(err)
	}
	if got := log.Get(res.State); !slices.Equal(got, []string{"researched", "handoff", "writer got to writer"}) || afterRan.Load() {
		t.Fatalf("log = %v (subgraph continued: %v)", got, afterRan.Load())
	}

	top := kernel.New(log).AddNode("n", func(context.Context, kernel.State) (*kernel.Command, error) {
		return kernel.GotoParent("x"), nil
	}).AddEdge(kernel.START, "n")
	if _, err := must(t, top).Invoke(ctx, kernel.Thread("t"), kernel.Values()); err == nil || !strings.Contains(err.Error(), "outside a subgraph") {
		t.Fatalf("top-level ToParent: %v", err)
	}
}

// InputChannels / OutputChannels keep a subgraph's private state: only
// declared channels are copied in and handed back.
func TestSubgraphInputOutputChannels(t *testing.T) {
	var sawLast atomic.Value
	sub := kernel.New(log, last).
		AddNode("a", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			sawLast.Store(last.Get(s))
			return kernel.Update(log.Set([]string{"from sub"}), last.Set("sub scratch")), nil
		}).
		AddEdge(kernel.START, "a").
		InputChannels(log).OutputChannels(log)
	g := kernel.New(log, last).
		AddNode("pre", appendLog("pre")).
		AddSubgraph("sub", sub).
		AddEdge(kernel.START, "pre").AddEdge("pre", "sub")
	res, err := must(t, g).Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil {
		t.Fatal(err)
	}
	if got := log.Get(res.State); !slices.Equal(got, []string{"pre", "from sub"}) || last.Get(res.State) != "pre" || sawLast.Load() != "" {
		t.Fatalf("log %v last %q sub saw last %q", got, last.Get(res.State), sawLast.Load())
	}
	if _, err := kernel.New(log).OutputChannels(last).AddEdge(kernel.START, kernel.END).Compile(); !errors.Is(err, kernel.ErrInvalidGraph) {
		t.Fatalf("undeclared output channel: %v", err)
	}
}

// Collecting a long subgraph's output reads the saver a fixed number of
// times, not once per step.
func TestSubgraphOutputReadsAreConstant(t *testing.T) {
	steps := kernel.New(log, last)
	prev := kernel.START
	for i := range 30 {
		n := "s" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		steps.AddNode(n, appendLog(n)).AddEdge(prev, n)
		prev = n
	}
	cs := &recordCounter{Saver: checkpoint.NewMemory()}
	g := kernel.New(log, last).AddSubgraph("sub", steps).AddEdge(kernel.START, "sub")
	r, err := g.Compile(kernel.WithCheckpointer(cs), kernel.WithRecursionLimit(100))
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || len(log.Get(res.State)) != 30 {
		t.Fatalf("%v %v", err, log.Get(res.State))
	}
	if n := cs.reads.Load(); n > 5 {
		t.Fatalf("%d per-checkpoint Records reads", n)
	}
}

type recordCounter struct {
	checkpoint.Saver
	reads atomic.Int32
}

func (c *recordCounter) Records(ctx context.Context, thread, id string) ([]checkpoint.Record, error) {
	c.reads.Add(1)
	return c.Saver.Records(ctx, thread, id)
}

func (c *recordCounter) ThreadRecords(ctx context.Context, thread string) (map[string][]checkpoint.Record, error) {
	return c.Saver.(checkpoint.ThreadRecorder).ThreadRecords(ctx, thread)
}

func TestSubgraphCompileErrors(t *testing.T) {
	bad := kernel.New(log) // no edge from START
	if _, err := kernel.New(log).AddSubgraph("s", bad).AddEdge(kernel.START, "s").Compile(); !errors.Is(err, kernel.ErrInvalidGraph) {
		t.Fatalf("err = %v", err)
	}
}

// With Config.Subgraphs the subgraph's events join the parent's stream
// under its namespace; without it only the parent's own events come.
// Config.Debug adds task-start events.
func TestSubgraphEventsStream(t *testing.T) {
	sub := kernel.New(log, last).
		AddNode("inner_step", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			kernel.Emit(ctx, "from inside")
			return kernel.Update(log.Set([]string{"inner"})), nil
		}).
		AddEdge(kernel.START, "inner_step")
	g := kernel.New(log, last).AddSubgraph("sub", sub).AddEdge(kernel.START, "sub")
	r := must(t, g)
	collect := func(cfg kernel.Config) (own, nested []string) {
		t.Helper()
		_, err := r.Stream(ctx, cfg, kernel.Values(), func(ev kernel.Event) error {
			tag := string(ev.Kind) + ":" + ev.Node
			if len(ev.Namespace) > 0 {
				nested = append(nested, strings.Split(ev.Namespace[0], ":")[0]+"/"+tag)
			} else {
				own = append(own, tag)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return own, nested
	}
	own, nested := collect(kernel.Thread("plain"))
	if len(nested) != 0 || !slices.Contains(own, "updates:sub") {
		t.Fatalf("plain stream: own %v nested %v", own, nested)
	}
	cfg := kernel.Thread("deep")
	cfg.Subgraphs, cfg.Debug = true, true
	own, nested = collect(cfg)
	for _, want := range []string{"sub/custom:inner_step", "sub/updates:inner_step", "sub/task:inner_step"} {
		if !slices.Contains(nested, want) {
			t.Fatalf("missing %s in nested %v", want, nested)
		}
	}
	if !slices.Contains(own, "task:sub") || !slices.Contains(own, "updates:sub") {
		t.Fatalf("own events %v", own)
	}
}

// A subgraph over channels of its own: In and Out map the state; it is
// still checkpointed and interruptible.
func TestSubgraphMapped(t *testing.T) {
	query := kernel.NewChannel[string]("query")
	answer := kernel.NewChannel[string]("answer")
	sub := kernel.New(query, answer).
		AddNode("answer", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			ok, err := kernel.InterruptAs[bool](ctx, "answer "+query.Get(s)+"?")
			if err != nil {
				return nil, err
			}
			return kernel.Update(answer.Set(fmt.Sprintf("%s: %v", query.Get(s), ok))), nil
		}).
		AddEdge(kernel.START, "answer")
	g := kernel.New(log, last).
		AddSubgraphMapped("ask", sub, kernel.SubgraphMapping{
			In:  func(p kernel.State) []kernel.Write { return []kernel.Write{query.Set(last.Get(p))} },
			Out: func(s kernel.State) []kernel.Write { return []kernel.Write{log.Set([]string{answer.Get(s)})} },
		}).
		AddEdge(kernel.START, "ask")
	r := must(t, g)
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values(last.Set("tea")))
	if err != nil || len(res.Interrupts) != 1 || string(res.Interrupts[0].Value) != `"answer tea?"` {
		t.Fatalf("%v %+v", err, res)
	}
	if res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.Resume(true)); err != nil {
		t.Fatal(err)
	}
	if got := log.Get(res.State); !slices.Equal(got, []string{"tea: true"}) || last.Get(res.State) != "tea" {
		t.Fatalf("log %v last %q", got, last.Get(res.State))
	}
	if _, err := kernel.New(log).AddSubgraphMapped("s", sub, kernel.SubgraphMapping{}).AddEdge(kernel.START, "s").Compile(); !errors.Is(err, kernel.ErrInvalidGraph) {
		t.Fatalf("no In: %v", err)
	}
}
