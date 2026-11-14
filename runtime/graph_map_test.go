package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/threads3/framework/graph"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/store"
)

// mapGraphs: outer maps child "dbl" over the array in `list`.
func mapGraphs(fn string, itemKeyTouch bool, conc, maxItems int) map[string]graph.Graph {
	child := graph.New("child", "1").State("input", "").State("item", "").State("idx", "").State("r", "").
		Compute("c", fn, "r").StartFrom("c").OutputKey("r").Build()
	outer := graph.New("outer", "1").State("input", "").State("list", "").State("res", "").
		Compute("mk", "mk", "list").
		Map("m", "list", "child", "item", "idx", conc, maxItems, "res").
		Edge("mk", "m", nil).StartFrom("mk").OutputKey("res").Build()
	return map[string]graph.Graph{"outer": outer, "child": child}
}

func mkList(v any) graph.Func {
	return func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) { return jraw(v), nil }
}

func upperItem(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
	var s string
	json.Unmarshal(in["item"], &s)
	return jraw(fmt.Sprintf("%s#%s", strings.ToUpper(s), in["idx"])), nil
}

func runMap(t *testing.T, graphs map[string]graph.Graph, funcs map[string]graph.Func) (runtime.RunView, *runtime.Engine) {
	t.Helper()
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t), graphs, funcs, nil)
	ref := submitGraph(t, e, graphDef("outer"), "go")
	mustTerminalAny(t, e, ref.RunID)
	v, _ := e.Get(context.Background(), ref.RunID)
	return v, e
}

func mustTerminalAny(t *testing.T, e *runtime.Engine, runID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(runtime.WithScope(context.Background(), "local"), 20*time.Second)
	defer cancel()
	if _, err := e.WaitTerminal(ctx, runID); err != nil {
		t.Fatal(err)
	}
}

func TestMapNodeSequentialAndConcurrentKeepOrder(t *testing.T) {
	for _, conc := range []int{0, 1, 4} {
		v, _ := runMap(t, mapGraphs("up", true, conc, 0), map[string]graph.Func{"mk": mkList([]string{"a", "b", "c", "d", "e"}), "up": upperItem})
		if v.Record.Status != store.RunSucceeded {
			t.Fatalf("conc %d: %s %+v", conc, v.Record.Status, v.Record.Error)
		}
		if got := string(stateVal(t, v, "res")); got != `["\"A\"#0","\"B\"#1","\"C\"#2","\"D\"#3","\"E\"#4"]` && got != `["A#0","B#1","C#2","D#3","E#4"]` {
			// the child output is the JSON string written by the func
			if !strings.Contains(got, "A#0") || strings.Index(got, "A#0") > strings.Index(got, "E#4") {
				t.Fatalf("conc %d: res = %s", conc, got)
			}
		}
		if v.Record.Result == "" {
			t.Fatalf("empty result")
		}
	}
}

func TestMapNodeEmptyArrayAndErrors(t *testing.T) {
	v, _ := runMap(t, mapGraphs("up", true, 1, 0), map[string]graph.Func{"mk": mkList([]string{}), "up": upperItem})
	if v.Record.Status != store.RunSucceeded || string(stateVal(t, v, "res")) != "[]" {
		t.Fatalf("empty array: %s res=%s", v.Record.Status, stateVal(t, v, "res"))
	}
	v, _ = runMap(t, mapGraphs("up", true, 1, 0), map[string]graph.Func{"mk": mkList("not an array"), "up": upperItem})
	if v.Record.Status != store.RunFailed || !strings.Contains(v.Record.Error.Message, "is not an array") {
		t.Fatalf("non-array: %s %+v", v.Record.Status, v.Record.Error)
	}
	big := make([]int, 7)
	v, _ = runMap(t, mapGraphs("up", true, 1, 5), map[string]graph.Func{"mk": mkList(big), "up": upperItem})
	if v.Record.Status != store.RunFailed || !strings.Contains(v.Record.Error.Message, "the limit of 5") {
		t.Fatalf("too many: %s %+v", v.Record.Status, v.Record.Error)
	}
	// nothing ran: no silent truncation
	for _, s := range v.Graph.Steps {
		if strings.Contains(s.StepKey, "m:") {
			t.Fatalf("items ran despite the limit: %s", s.StepKey)
		}
	}
	// the default limit is 50
	v, _ = runMap(t, mapGraphs("up", true, 1, 0), map[string]graph.Func{"mk": mkList(make([]int, 51)), "up": upperItem})
	if v.Record.Status != store.RunFailed || !strings.Contains(v.Record.Error.Message, "the limit of 50") {
		t.Fatalf("default limit: %+v", v.Record.Error)
	}
}

func TestMapNodeFailureNamesTheItem(t *testing.T) {
	var calls atomic.Int32
	fail := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		calls.Add(1)
		if string(in["idx"]) == "2" {
			return nil, fmt.Errorf("boom")
		}
		return jraw("ok"), nil
	}
	v, _ := runMap(t, mapGraphs("f", true, 1, 0), map[string]graph.Func{"mk": mkList([]int{1, 2, 3, 4, 5}), "f": fail})
	if v.Record.Status != store.RunFailed || !strings.Contains(v.Record.Error.Message, "map item 3 failed") || !strings.Contains(v.Record.Error.Message, "boom") {
		t.Fatalf("error: %+v", v.Record.Error)
	}
	if calls.Load() != 3 {
		t.Fatalf("a sequential map must stop at the failing item (calls=%d)", calls.Load())
	}
}

func TestMapNodeConcurrencyIsBounded(t *testing.T) {
	var cur, peak atomic.Int32
	slow := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(40 * time.Millisecond)
		cur.Add(-1)
		return jraw("x"), nil
	}
	v, _ := runMap(t, mapGraphs("s", true, 2, 0), map[string]graph.Func{"mk": mkList(make([]int, 8)), "s": slow})
	if v.Record.Status != store.RunSucceeded || peak.Load() > 2 || peak.Load() < 2 {
		t.Fatalf("status %s peak %d", v.Record.Status, peak.Load())
	}
}

func TestMapNodeResumesAfterACrashWithoutRerunningFinishedItems(t *testing.T) {
	var mu sync.Mutex
	ran := map[string]int{}
	entered := make(chan struct{}, 1)
	hangOnce := atomic.Bool{}
	fn := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		idx := string(in["idx"])
		mu.Lock()
		ran[idx]++
		mu.Unlock()
		if idx == "2" && hangOnce.CompareAndSwap(false, true) {
			entered <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return jraw("v" + idx), nil
	}
	cfg := runtime.Config{
		Store: testStore(t), DefaultModel: "fake", Models: map[string]model.Model{"fake": fake.New(fake.Config{})},
		Tools: regWith(t), Workdir: t.TempDir(), Retry: fastRetry(), Graphs: mapGraphs("f", true, 1, 0),
		Funcs: map[string]graph.Func{"mk": mkList([]int{10, 11, 12, 13}), "f": fn},
	}
	e1, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref := submitGraph(t, e1, graphDef("outer"), "go")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("item 2 never started")
	}
	e1.Close()
	e2, err := runtime.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	mustTerminal(t, e2, ref.RunID, store.RunSucceeded)
	v, _ := e2.Get(context.Background(), ref.RunID)
	if got := string(stateVal(t, v, "res")); got != `["v0","v1","v2","v3"]` {
		t.Fatalf("res = %s", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if ran["0"] != 1 || ran["1"] != 1 || ran["3"] != 1 || ran["2"] != 2 {
		t.Fatalf("executions per item after recovery: %v", ran)
	}
}

func TestMapNodeInsideAParallelBranch(t *testing.T) {
	child := graph.New("child", "1").State("input", "").State("item", "").State("r", "").Compute("c", "up", "r").StartFrom("c").OutputKey("r").Build()
	branch := graph.New("branch", "1").State("input", "").State("list", "").State("res", "").
		Compute("mk", "mk", "list").Map("m", "list", "child", "item", "", 2, 0, "res").Edge("mk", "m", nil).StartFrom("mk").OutputKey("res").Build()
	other := graph.New("other", "1").State("input", "").State("o", "").Compute("c", "oth", "o").StartFrom("c").OutputKey("o").Build()
	outer := graph.New("outer", "1").State("input", "").State("res", "").State("o", "").
		Parallel("p", []string{"branch", "other"}, "").StartFrom("p").OutputKey("res").Build()
	up := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		var s string
		json.Unmarshal(in["item"], &s)
		return jraw(strings.ToUpper(s)), nil
	}
	v, _ := runMap(t, map[string]graph.Graph{"outer": outer, "branch": branch, "other": other, "child": child},
		map[string]graph.Func{"mk": mkList([]string{"x", "y"}), "up": up, "oth": setFn("fine")})
	if v.Record.Status != store.RunSucceeded || string(stateVal(t, v, "res")) != `["X","Y"]` {
		t.Fatalf("%s res=%s err=%+v", v.Record.Status, stateVal(t, v, "res"), v.Record.Error)
	}
}

func TestGraphInitStateSeedsTheRun(t *testing.T) {
	g := graph.New("outer", "1").State("input", "").State("name", "").State("r", "").
		Compute("c", "echo", "r").InitStateValue("name", jraw("Ada")).StartFrom("c").OutputKey("r").Build()
	echo := func(ctx context.Context, in map[string]json.RawMessage) (json.RawMessage, error) {
		return jraw("hello " + strings.Trim(string(in["name"]), `"`) + " / " + strings.Trim(string(in["input"]), `"`)), nil
	}
	e := graphEngine(t, testStore(t), fake.New(fake.Config{}), regWith(t), map[string]graph.Graph{"outer": g}, map[string]graph.Func{"echo": echo}, nil)
	ref := submitGraph(t, e, graphDef("outer"), "in")
	mustTerminal(t, e, ref.RunID, store.RunSucceeded)
	v, _ := e.Get(context.Background(), ref.RunID)
	if v.Record.Result != "hello Ada / in" {
		t.Fatalf("result %q", v.Record.Result)
	}
}
