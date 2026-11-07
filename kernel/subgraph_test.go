package kernel_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/threads3/framework/kernel"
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
