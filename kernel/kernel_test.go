package kernel_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint/sqlite"
	"github.com/threads3/framework/kernel/kvstore"
)

var (
	count = kernel.NewReducedChannel("count", kernel.Sum[int])
	log   = kernel.NewReducedChannel("log", kernel.Append[string])
	last  = kernel.NewChannel[string]("last")
)

var ctx = context.Background()

func node(name string, ws ...func(kernel.State) kernel.Write) kernel.Node {
	return func(_ context.Context, s kernel.State) (*kernel.Command, error) {
		out := []kernel.Write{log.Set([]string{name})}
		for _, w := range ws {
			out = append(out, w(s))
		}
		return kernel.Update(out...), nil
	}
}

func must(t *testing.T, g *kernel.Graph, opts ...kernel.CompileOption) *kernel.Runnable {
	t.Helper()
	r, err := g.Compile(opts...)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestLinearReducers(t *testing.T) {
	r := must(t, kernel.New(count, log, last).
		AddNode("a", node("a", func(kernel.State) kernel.Write { return count.Set(1) })).
		AddNode("b", node("b", func(s kernel.State) kernel.Write { return last.Set(fmt.Sprint(count.Get(s))) })).
		AddEdge(kernel.START, "a").AddEdge("a", "b").AddEdge("b", kernel.END))
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(41)))
	if err != nil {
		t.Fatal(err)
	}
	type out struct {
		Count int      `json:"count"`
		Log   []string `json:"log"`
		Last  string   `json:"last"`
	}
	got, err := kernel.DecodeState[out](res.State)
	if err != nil || got.Count != 42 || got.Last != "42" || !slices.Equal(got.Log, []string{"a", "b"}) {
		t.Fatalf("state = %+v, %v", got, err)
	}
	// A second input continues the thread: reducers fold into the old state.
	res, _ = r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if count.Get(res.State) != 43 || len(log.Get(res.State)) != 4 {
		t.Fatalf("second run: count=%d log=%v", count.Get(res.State), log.Get(res.State))
	}
}

func TestParallelFanInAndInvalidUpdate(t *testing.T) {
	var cRuns atomic.Int32
	g := kernel.New(count, log, last).
		AddNode("a", node("a")).AddNode("b", node("b")).
		AddNode("c", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			cRuns.Add(1)
			return kernel.Update(log.Set([]string{"c"})), nil
		}).
		AddEdge(kernel.START, "a").AddEdge(kernel.START, "b").AddEdge("a", "c").AddEdge("b", "c")
	res, err := must(t, g).Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil {
		t.Fatal(err)
	}
	if got := log.Get(res.State); !slices.Equal(got, []string{"a", "b", "c"}) || cRuns.Load() != 1 {
		t.Fatalf("log=%v c ran %d", got, cRuns.Load())
	}

	bad := kernel.New(last).
		AddNode("a", func(context.Context, kernel.State) (*kernel.Command, error) { return kernel.Update(last.Set("a")), nil }).
		AddNode("b", func(context.Context, kernel.State) (*kernel.Command, error) { return kernel.Update(last.Set("b")), nil }).
		AddEdge(kernel.START, "a").AddEdge(kernel.START, "b")
	if _, err := must(t, bad).Invoke(ctx, kernel.Thread("t"), kernel.Values()); !errors.Is(err, kernel.ErrInvalidUpdate) {
		t.Fatalf("double write: %v", err)
	}
}

func TestConditionalLoopAndRecursionLimit(t *testing.T) {
	g := kernel.New(count, log).
		AddNode("inc", node("inc", func(kernel.State) kernel.Write { return count.Set(1) })).
		AddEdge(kernel.START, "inc").
		AddConditionalEdges("inc", func(s kernel.State) string {
			if count.Get(s) < 3 {
				return "inc"
			}
			return kernel.END
		}, "inc", kernel.END)
	res, err := must(t, g).Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || count.Get(res.State) != 3 {
		t.Fatalf("count=%d err=%v", count.Get(res.State), err)
	}
	r := must(t, g, kernel.WithRecursionLimit(2))
	if res, err := r.Invoke(ctx, kernel.Thread("u"), kernel.Values()); !errors.Is(err, kernel.ErrRecursionLimit) || count.Get(res.State) != 2 {
		t.Fatalf("limit: %v", err)
	}
	// The thread keeps its progress: continuing finishes it.
	if res, err := r.Invoke(ctx, kernel.Thread("u"), nil); err != nil || count.Get(res.State) != 3 {
		t.Fatalf("continue: %v %v", err, res)
	}
}

func TestGotoAndSend(t *testing.T) {
	items := kernel.NewChannel[[]string]("items")
	item := kernel.NewChannel[string]("item")
	g := kernel.New(log, items, item).
		AddNode("router", func(context.Context, kernel.State) (*kernel.Command, error) {
			return kernel.Goto("split"), nil
		}).
		AddNode("never", node("never")).
		AddNode("split", node("split")).
		AddNode("work", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			return kernel.Update(log.Set([]string{"w:" + item.Get(s)})), nil
		}).
		AddNode("join", node("join")).
		AddEdge(kernel.START, "router").AddEdge("router", "never").
		AddSendEdges("split", func(s kernel.State) []kernel.Send {
			var out []kernel.Send
			for _, it := range items.Get(s) {
				out = append(out, kernel.Send{Node: "work", Update: []kernel.Write{item.Set(it)}})
			}
			return out
		}).
		AddEdge("work", "join")
	res, err := must(t, g).Invoke(ctx, kernel.Thread("t"), kernel.Values(items.Set([]string{"x", "y", "z"})))
	if err != nil {
		t.Fatal(err)
	}
	if got := log.Get(res.State); !slices.Equal(got, []string{"split", "w:x", "w:y", "w:z", "join"}) {
		t.Fatalf("log = %v", got)
	}
	if _, ok := item.Lookup(res.State); ok {
		t.Fatal("a Send overlay leaked into the state")
	}
}

func TestInterruptResume(t *testing.T) {
	var runs atomic.Int32
	answer := kernel.NewChannel[string]("answer")
	g := kernel.New(answer, log).
		AddNode("ask", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			runs.Add(1)
			name, err := kernel.InterruptAs[string](ctx, "name?")
			if err != nil {
				return nil, err
			}
			city, err := kernel.InterruptAs[string](ctx, "city?")
			if err != nil {
				return nil, err
			}
			return kernel.Update(answer.Set(name + "@" + city)), nil
		}).
		AddNode("after", node("after")).
		AddEdge(kernel.START, "ask").AddEdge("ask", "after")
	r := must(t, g)
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || !res.Interrupted() || string(res.Interrupts[0].Value) != `"name?"` {
		t.Fatalf("first: %+v %v", res, err)
	}
	snap, _ := r.GetState(ctx, kernel.Thread("t"))
	if len(snap.Interrupts) != 1 || !slices.Equal(snap.Next, []string{"ask"}) {
		t.Fatalf("snapshot: %+v", snap)
	}
	// Continuing without a resume value keeps waiting (the node is not re-run).
	if res, _ := r.Invoke(ctx, kernel.Thread("t"), nil); !res.Interrupted() || runs.Load() != 1 {
		t.Fatalf("continue: %+v runs=%d", res, runs.Load())
	}
	res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.Resume("ann"))
	if err != nil || !res.Interrupted() || string(res.Interrupts[0].Value) != `"city?"` {
		t.Fatalf("second: %+v %v", res, err)
	}
	res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.Resume("oslo"))
	if err != nil || res.Interrupted() || answer.Get(res.State) != "ann@oslo" || runs.Load() != 3 {
		t.Fatalf("done: %+v %v runs=%d", answer.Get(res.State), err, runs.Load())
	}
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Resume("x")); !errors.Is(err, kernel.ErrNoInterrupt) {
		t.Fatalf("resume without interrupt: %v", err)
	}
}

func TestResumeEachParallel(t *testing.T) {
	ask := func(q string) kernel.Node {
		return func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			a, err := kernel.InterruptAs[string](ctx, q)
			if err != nil {
				return nil, err
			}
			return kernel.Update(log.Set([]string{q + "=" + a})), nil
		}
	}
	r := must(t, kernel.New(log).AddNode("p", ask("p")).AddNode("q", ask("q")).
		AddEdge(kernel.START, "p").AddEdge(kernel.START, "q"))
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || len(res.Interrupts) != 2 {
		t.Fatalf("%+v %v", res, err)
	}
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Resume("x")); err == nil {
		t.Fatal("single resume for two interrupts accepted")
	}
	m := map[string]any{}
	for _, it := range res.Interrupts {
		m[it.ID] = "ans-" + it.Node
	}
	res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.ResumeEach(m))
	if err != nil || res.Interrupted() || !slices.Equal(log.Get(res.State), []string{"p=ans-p", "q=ans-q"}) {
		t.Fatalf("%v %v", log.Get(res.State), err)
	}
}

func TestRecoveryRunsOnlyUnfinishedTasks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "k.db")
	var aRuns, bRuns atomic.Int32
	failB := atomic.Bool{}
	failB.Store(true)
	build := func() *kernel.Runnable {
		s, err := sqlite.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return must(t, kernel.New(log, count).
			AddNode("a", func(context.Context, kernel.State) (*kernel.Command, error) {
				aRuns.Add(1)
				return kernel.Update(count.Set(1)), nil
			}).
			AddNode("b", func(context.Context, kernel.State) (*kernel.Command, error) {
				bRuns.Add(1)
				if failB.Load() {
					return nil, errors.New("boom")
				}
				return kernel.Update(count.Set(10)), nil
			}).
			AddEdge(kernel.START, "a").AddEdge(kernel.START, "b"), kernel.WithCheckpointer(s))
	}
	var nerr *kernel.NodeError
	if _, err := build().Invoke(ctx, kernel.Thread("t"), kernel.Values()); !errors.As(err, &nerr) || nerr.Node != "b" {
		t.Fatalf("first: %v", err)
	}
	failB.Store(false)
	res, err := build().Invoke(ctx, kernel.Thread("t"), nil) // a new process on the same file
	if err != nil || count.Get(res.State) != 11 || aRuns.Load() != 1 || bRuns.Load() != 2 {
		t.Fatalf("recovered: count=%d a=%d b=%d err=%v", count.Get(res.State), aRuns.Load(), bRuns.Load(), err)
	}
}

func TestRetryPolicyAndPanic(t *testing.T) {
	var n atomic.Int32
	g := kernel.New(count).
		AddNode("flaky", func(context.Context, kernel.State) (*kernel.Command, error) {
			if n.Add(1) < 3 {
				return nil, errors.New("transient")
			}
			return kernel.Update(count.Set(1)), nil
		}, kernel.WithRetry(kernel.RetryPolicy{MaxAttempts: 3, InitialInterval: time.Millisecond})).
		AddEdge(kernel.START, "flaky")
	if res, err := must(t, g).Invoke(ctx, kernel.Thread("t"), kernel.Values()); err != nil || count.Get(res.State) != 1 || n.Load() != 3 {
		t.Fatalf("retry: %v n=%d", err, n.Load())
	}
	p := kernel.New(count).AddNode("p", func(context.Context, kernel.State) (*kernel.Command, error) { panic("oops") }).AddEdge(kernel.START, "p")
	if _, err := must(t, p).Invoke(ctx, kernel.Thread("t"), kernel.Values()); err == nil {
		t.Fatal("panic not reported")
	}
}

func TestStaticInterrupts(t *testing.T) {
	g := kernel.New(log).AddNode("a", node("a")).AddNode("b", node("b")).AddNode("c", node("c")).
		AddEdge(kernel.START, "a").AddEdge("a", "b").AddEdge("b", "c")
	r := must(t, g, kernel.WithInterruptBefore("b"), kernel.WithInterruptAfter("b"))
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil || !res.Interrupted() || res.Interrupts[0].Static != "before" || !slices.Equal(log.Get(res.State), []string{"a"}) {
		t.Fatalf("before: %+v %v", res, err)
	}
	res, err = r.Invoke(ctx, kernel.Thread("t"), nil)
	if err != nil || !res.Interrupted() || res.Interrupts[0].Static != "after" || !slices.Equal(log.Get(res.State), []string{"a", "b"}) {
		t.Fatalf("after: %+v %v", res, err)
	}
	res, err = r.Invoke(ctx, kernel.Thread("t"), kernel.Resume(nil))
	if err != nil || res.Interrupted() || !slices.Equal(log.Get(res.State), []string{"a", "b", "c"}) {
		t.Fatalf("done: %+v %v", res, err)
	}
}

func TestHistoryTimeTravelAndFork(t *testing.T) {
	var bRuns atomic.Int32
	g := kernel.New(log, last).AddNode("a", node("a")).
		AddNode("b", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			bRuns.Add(1)
			return kernel.Update(log.Set([]string{"b:" + last.Get(s)})), nil
		}).
		AddEdge(kernel.START, "a").AddEdge("a", "b")
	r := must(t, g)
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values(last.Set("orig"))); err != nil {
		t.Fatal(err)
	}
	hist, err := r.History(ctx, "t", 0)
	if err != nil || len(hist) != 3 || hist[0].Source != "loop" || hist[2].Source != "input" {
		t.Fatalf("history: %+v %v", hist, err)
	}
	beforeB := hist[1] // after a, b scheduled
	if !slices.Equal(beforeB.Next, []string{"b"}) {
		t.Fatalf("next: %v", beforeB.Next)
	}
	// Replay from the past checkpoint: b's recorded result is reused.
	res, err := r.Invoke(ctx, beforeB.Config(), nil)
	if err != nil || bRuns.Load() != 1 || !slices.Equal(log.Get(res.State), []string{"a", "b:orig"}) {
		t.Fatalf("replay: %v %v b=%d", log.Get(res.State), err, bRuns.Load())
	}
	// Fork: edit the past state, b runs again on the edited state.
	fork, err := r.UpdateState(ctx, beforeB.Config(), "", last.Set("edited"))
	if err != nil {
		t.Fatal(err)
	}
	res, err = r.Invoke(ctx, fork, nil)
	if err != nil || bRuns.Load() != 2 || !slices.Equal(log.Get(res.State), []string{"a", "b:edited"}) {
		t.Fatalf("fork: %v %v b=%d", log.Get(res.State), err, bRuns.Load())
	}
	// as_node: writing as "a" schedules b.
	cfg, err := r.UpdateState(ctx, kernel.Thread("t"), "a", log.Set([]string{"manual"}))
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := r.GetState(ctx, cfg); !slices.Equal(s.Next, []string{"b"}) {
		t.Fatalf("as_node next: %v", s.Next)
	}
}

func TestStreamEvents(t *testing.T) {
	g := kernel.New(log).
		AddNode("a", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			kernel.Emit(ctx, map[string]int{"progress": 50})
			info, _ := kernel.Info(ctx)
			return kernel.Update(log.Set([]string{info.Node})), nil
		}).
		AddEdge(kernel.START, "a")
	var mu sync.Mutex
	var kinds []kernel.EventKind
	_, err := must(t, g).Stream(ctx, kernel.Thread("t"), kernel.Values(), func(ev kernel.Event) error {
		mu.Lock()
		defer mu.Unlock()
		kinds = append(kinds, ev.Kind)
		if ev.Kind == kernel.EventCustom && string(ev.Value) != `{"progress":50}` {
			t.Errorf("custom = %s", ev.Value)
		}
		return nil
	})
	want := []kernel.EventKind{kernel.EventValues, kernel.EventCustom, kernel.EventUpdates, kernel.EventValues}
	if err != nil || !slices.Equal(kinds, want) {
		t.Fatalf("kinds = %v, %v", kinds, err)
	}
	stop := errors.New("stop")
	if _, err := must(t, g).Stream(ctx, kernel.Thread("u"), kernel.Values(), func(kernel.Event) error { return stop }); !errors.Is(err, stop) {
		t.Fatalf("callback error: %v", err)
	}
}

func TestCompileValidation(t *testing.T) {
	n := node("x")
	cases := map[string]*kernel.Graph{
		"no start":       kernel.New(log).AddNode("a", n),
		"unknown target": kernel.New(log).AddNode("a", n).AddEdge(kernel.START, "b"),
		"dup node":       kernel.New(log).AddNode("a", n).AddNode("a", n).AddEdge(kernel.START, "a"),
		"reserved name":  kernel.New(log).AddNode("__x", n).AddEdge(kernel.START, "__x"),
		"dup channel":    kernel.New(log, log).AddNode("a", n).AddEdge(kernel.START, "a"),
		"bad cond":       kernel.New(log).AddNode("a", n).AddEdge(kernel.START, "a").AddConditionalEdges("a", func(kernel.State) string { return "" }, "zz"),
	}
	for name, g := range cases {
		if _, err := g.Compile(); !errors.Is(err, kernel.ErrInvalidGraph) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := kernel.New(log).AddNode("a", n).AddEdge(kernel.START, "a").Compile(kernel.WithInterruptBefore("zz")); err == nil {
		t.Error("interrupt on unknown node accepted")
	}
	r := must(t, kernel.New(log).AddNode("a", n).AddEdge(kernel.START, "a"))
	if _, err := r.Invoke(ctx, kernel.Thread("none"), nil); !errors.Is(err, kernel.ErrNoThread) {
		t.Errorf("continue without thread: %v", err)
	}
	unknown := kernel.NewChannel[int]("unknown")
	if _, err := r.Invoke(ctx, kernel.Thread("x"), kernel.Values(unknown.Set(1))); !errors.Is(err, kernel.ErrInvalidUpdate) {
		t.Errorf("unknown channel: %v", err)
	}
}

// Nodes see the invocation's context and the compiled-in store; a graph
// invoked from inside a node inherits what it leaves unset.
func TestRuntimeContextAndStore(t *testing.T) {
	type user struct{ ID string }
	st := kvstore.NewMemory(nil)
	inner := kernel.New(log).
		AddNode("remember", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			rt, _ := kernel.GetRuntime(ctx)
			u, ok := kernel.ContextAs[user](ctx)
			if !ok || rt.Store == nil || rt.Task.Node != "remember" {
				return nil, fmt.Errorf("inner runtime: %+v %v", rt, ok)
			}
			return nil, rt.Store.Put(ctx, []string{u.ID, "notes"}, "n1", map[string]any{"by": "inner"})
		}).
		AddEdge(kernel.START, "remember")
	innerR := must(t, inner)
	outer := kernel.New(log).
		AddNode("call", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			if _, err := innerR.Invoke(ctx, kernel.Thread("inner"), kernel.Values()); err != nil {
				return nil, err
			}
			u, _ := kernel.ContextAs[user](ctx)
			return kernel.Update(log.Set([]string{u.ID})), nil
		}).
		AddEdge(kernel.START, "call")
	r := must(t, outer, kernel.WithStore(st))
	res, err := r.Invoke(ctx, kernel.Thread("t").WithContext(user{ID: "alice"}), kernel.Values())
	if err != nil || !slices.Equal(log.Get(res.State), []string{"alice"}) {
		t.Fatalf("%v %v", res, err)
	}
	if it, err := st.Get(ctx, []string{"alice", "notes"}, "n1"); err != nil || !strings.Contains(string(it.Value), "inner") {
		t.Fatalf("store write from the inner graph: %+v %v", it, err)
	}
	if _, ok := kernel.GetRuntime(ctx); ok {
		t.Fatal("runtime outside an invocation")
	}
}

// A cached node runs once per distinct input within its TTL; the reused
// result is marked, and nodes without a policy always run.
func TestNodeCache(t *testing.T) {
	var runs atomic.Int32
	g := kernel.New(last, log).
		AddNode("slow", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			runs.Add(1)
			return kernel.Update(log.Set([]string{"len " + fmt.Sprint(len(last.Get(s)))})), nil
		}, kernel.WithCachePolicy(kernel.CachePolicy{TTL: time.Minute, Key: func(s kernel.State) string { return last.Get(s) }})).
		AddEdge(kernel.START, "slow")
	r := must(t, g, kernel.WithCache(kernel.NewMemoryCache(10)))
	var cached []bool
	run := func(thread, in string) {
		t.Helper()
		_, err := r.Stream(ctx, kernel.Thread(thread), kernel.Values(last.Set(in)), func(ev kernel.Event) error {
			if ev.Kind == kernel.EventUpdates {
				cached = append(cached, ev.Cached)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	run("a", "abc")
	run("b", "abc")
	run("c", "abcd")
	if runs.Load() != 2 || !slices.Equal(cached, []bool{false, true, false}) {
		t.Fatalf("runs = %d cached = %v", runs.Load(), cached)
	}
	s, _ := r.GetState(ctx, kernel.Thread("b"))
	if got := log.Get(s.State); !slices.Equal(got, []string{"len 3"}) {
		t.Fatalf("cached writes = %v", got)
	}
	if _, err := must(t, g).Invoke(ctx, kernel.Thread("x"), kernel.Values(last.Set("abc"))); err != nil || runs.Load() != 3 {
		t.Fatalf("without a cache the policy must be ignored: runs = %d %v", runs.Load(), err)
	}
}

func TestMemoryCacheEvictsAndExpires(t *testing.T) {
	c := kernel.NewMemoryCache(2)
	_ = c.Put(ctx, "a", []byte("1"), 0)
	_ = c.Put(ctx, "b", []byte("2"), 0)
	_, _, _ = c.Get(ctx, "a") // a is now the most recent
	_ = c.Put(ctx, "c", []byte("3"), 0)
	if _, ok, _ := c.Get(ctx, "b"); ok {
		t.Fatal("least recently used entry kept")
	}
	if v, ok, _ := c.Get(ctx, "a"); !ok || string(v) != "1" {
		t.Fatal("recent entry evicted")
	}
	_ = c.Put(ctx, "d", []byte("4"), 10*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if _, ok, _ := c.Get(ctx, "d"); ok {
		t.Fatal("expired entry returned")
	}
}

// TaskInfo.StepsLeft counts the supersteps left before ErrRecursionLimit.
func TestStepsLeft(t *testing.T) {
	var seen []int
	g := kernel.New(count).
		AddNode("n", func(ctx context.Context, s kernel.State) (*kernel.Command, error) {
			info, _ := kernel.Info(ctx)
			seen = append(seen, info.StepsLeft)
			return kernel.Goto("n"), nil
		}).
		AddEdge(kernel.START, "n")
	r, err := g.Compile(kernel.WithRecursionLimit(3))
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.Invoke(context.Background(), kernel.Thread("sl"), kernel.Values())
	if !errors.Is(err, kernel.ErrRecursionLimit) {
		t.Fatalf("err %v", err)
	}
	if !slices.Equal(seen, []int{3, 2, 1}) {
		t.Fatalf("StepsLeft %v", seen)
	}
}
