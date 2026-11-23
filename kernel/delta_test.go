package kernel_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
)

// A long thread stores deltas: the appended list items and changed
// channels only, never the whole history per step; a cold reader (another
// Runnable on the same saver) sees exactly the same states.
func TestCheckpointDeltas(t *testing.T) {
	big := strings.Repeat("x", 2000)
	loop := func() *kernel.Graph {
		return kernel.New(count, log, last).
			AddNode("step", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
				return kernel.Update(log.Set([]string{fmt.Sprint(big, count.Get(s))}), count.Set(1), last.Set("same")), nil
			}).
			AddEdge(kernel.START, "step").
			AddConditionalEdges("step", func(s kernel.State) string {
				if count.Get(s) >= 150 {
					return kernel.END
				}
				return "step"
			}, "step", kernel.END)
	}
	saver := checkpoint.NewMemory()
	r := must(t, loop(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(200))
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(0))); err != nil {
		t.Fatal(err)
	}
	raw, _ := saver.List(ctx, "t", 0)
	stored, full, anchors := 0, 0, 0
	for _, cp := range raw {
		b, _ := json.Marshal(cp)
		stored += len(b)
		switch {
		case cp.Base == "":
			full++
		case cp.Base != cp.ParentID:
			anchors++
		}
		if cp.Depth >= 128 {
			t.Fatalf("delta chain too long: %d", cp.Depth)
		}
	}
	if full != 1 || anchors != 2 { // one anchor per 64 steps, full only at the start
		t.Fatalf("%d full checkpoints, %d anchors of %d", full, anchors, len(raw))
	}
	// whole states would be ~ n²/2 × 2 KB ≈ 22 MB
	if stored > 1_000_000 {
		t.Fatalf("stored %d bytes for %d checkpoints", stored, len(raw))
	}
	kernel.DropResolved()
	cold := must(t, loop(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(200))
	hot, err := r.History(ctx, "t", 0)
	if err != nil {
		t.Fatal(err)
	}
	coldH, err := cold.History(ctx, "t", 0)
	if err != nil || len(coldH) != len(hot) {
		t.Fatalf("history: %v %d/%d", err, len(coldH), len(hot))
	}
	for i := range hot {
		a, _ := json.Marshal(hot[i].State.Values())
		b, _ := json.Marshal(coldH[i].State.Values())
		if string(a) != string(b) {
			t.Fatalf("checkpoint %d differs", i)
		}
	}
	mid := coldH[len(coldH)/2]
	kernel.DropResolved()
	s, err := must(t, loop(), kernel.WithCheckpointer(saver)).GetState(ctx, mid.Config())
	if err != nil || len(log.Get(s.State)) != count.Get(s.State) {
		t.Fatalf("cold time travel: %v log=%d count=%d", err, len(log.Get(s.State)), count.Get(s.State))
	}
	if got := len(log.Get(coldH[0].State)); got != 150 {
		t.Fatalf("final log: %d", got)
	}
}

// readCounter counts the reads a cold load makes.
type readCounter struct {
	*checkpoint.Memory
	gets, lists int
}

func (s *readCounter) Get(ctx context.Context, thread, id string) (*checkpoint.Checkpoint, error) {
	s.gets++
	return s.Memory.Get(ctx, thread, id)
}

func (s *readCounter) List(ctx context.Context, thread string, limit int) ([]checkpoint.Checkpoint, error) {
	s.lists++
	return s.Memory.List(ctx, thread, limit)
}

// A channel with an append tail (agentkit's messages) grows by its new
// items: a step neither re-encodes nor copies the list, the stored delta
// holds the new items only, and a cold reader rebuilds every state — the
// latest with one List of the delta chain instead of a Get per level.
func TestAppendTailDeltas(t *testing.T) {
	items := kernel.NewReducedChannel("items", kernel.Append[string]).
		WithClone(slices.Clone[[]string]).
		WithAppendTail(func(old, upd []string, _ bool) ([]string, []string, bool) {
			return append(slices.Clone(old), upd...), upd, true
		})
	loop := func() *kernel.Graph {
		return kernel.New(count, items).
			AddNode("step", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
				n := count.Get(s)
				ws := []kernel.Write{count.Set(1), items.Set([]string{fmt.Sprint("item ", n)})}
				switch { // empty appends in the same step
				case n%7 == 0:
					ws = append(ws, items.Set(nil))
				case n%11 == 0:
					ws = append(ws, items.Set([]string{}))
				}
				return kernel.Update(ws...), nil
			}).
			AddEdge(kernel.START, "step").
			AddConditionalEdges("step", func(s kernel.State) string {
				if count.Get(s) >= 150 {
					return kernel.END
				}
				return "step"
			}, "step", kernel.END)
	}
	saver := &readCounter{Memory: checkpoint.NewMemory()}
	r := must(t, loop(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(200))
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(0), items.Set([]string{"seed"})))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"seed"}
	for i := range 150 {
		want = append(want, fmt.Sprint("item ", i))
	}
	if got := items.Get(res.State); !slices.Equal(got, want) {
		t.Fatalf("items: %d %v", len(got), got[:min(3, len(got))])
	}
	raw, _ := saver.Memory.List(ctx, "t", 0)
	for _, cp := range raw {
		if cp.Base == "" {
			continue
		}
		limit := 40 // one step's items
		if cp.Base != cp.ParentID {
			limit = 64 * 12 // an anchor: its segment's items
		}
		if _, full := cp.Values["items"]; full || len(cp.Appended["items"]) > limit {
			t.Fatalf("checkpoint %d stores the list: values %q appended %q", cp.Step, cp.Values["items"], cp.Appended["items"])
		}
	}
	whole, _ := json.Marshal(want)
	if got, ok := res.State.Raw("items"); !ok || string(got) != string(whole) {
		t.Fatalf("raw: %s", got)
	}

	kernel.DropResolved()
	saver.gets, saver.lists = 0, 0
	cold := must(t, loop(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(200))
	s, err := cold.GetState(ctx, kernel.Thread("t"))
	if err != nil || !slices.Equal(items.Get(s.State), want) {
		t.Fatalf("cold: %v %d", err, len(items.Get(s.State)))
	}
	// the checkpoint, its segment in one List, the two anchors behind it
	if saver.gets != 3 || saver.lists != 1 {
		t.Fatalf("cold load: %d gets, %d lists", saver.gets, saver.lists)
	}
	hot, _ := r.History(ctx, "t", 0)
	kernel.DropResolved()
	coldH, err := cold.History(ctx, "t", 0)
	if err != nil || len(coldH) != len(hot) {
		t.Fatalf("history: %v %d/%d", err, len(coldH), len(hot))
	}
	for i := range hot {
		a, _ := json.Marshal(hot[i].State.Values())
		b, _ := json.Marshal(coldH[i].State.Values())
		if string(a) != string(b) {
			t.Fatalf("checkpoint %d differs:\n%s\n%s", i, a, b)
		}
	}
	// the thread continues from the cold state
	res, err = cold.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(-150)))
	if err != nil || len(items.Get(res.State)) != 301 {
		t.Fatalf("continue: %v %d", err, len(items.Get(res.State)))
	}
}

// Prune keeps the newest checkpoints and what they decode against; the
// thread still reads and continues the same.
func TestPruneKeepsDecodableHistory(t *testing.T) {
	saver := checkpoint.NewMemory()
	g := func() *kernel.Graph {
		return kernel.New(count, log, last).
			AddNode("step", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
				return kernel.Update(log.Set([]string{fmt.Sprint(count.Get(s))}), count.Set(1)), nil
			}).
			AddEdge(kernel.START, "step").
			AddConditionalEdges("step", func(s kernel.State) string {
				if count.Get(s)%100 == 0 {
					return kernel.END
				}
				return "step"
			}, "step", kernel.END)
	}
	r := must(t, g(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(150))
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(0))); err != nil {
		t.Fatal(err)
	}
	before, _ := saver.List(ctx, "t", 0)
	n, err := r.Prune(ctx, "t", 5)
	if err != nil || n == 0 {
		t.Fatalf("prune: %d %v", n, err)
	}
	after, _ := saver.List(ctx, "t", 0)
	if len(after) != len(before)-n || len(after) < 5 || len(after) > 5+64+64 {
		t.Fatalf("kept %d of %d", len(after), len(before))
	}
	kernel.DropResolved()
	cold := must(t, g(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(150))
	h, err := cold.History(ctx, "t", 0)
	if err != nil || len(h) != len(after) || len(log.Get(h[0].State)) != 100 {
		t.Fatalf("history after prune: %v %d", err, len(h))
	}
	res, err := cold.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(0)))
	if err != nil || count.Get(res.State) != 200 {
		t.Fatalf("continue after prune: %v %v", err, res)
	}
}

// A very long thread stores every item a bounded number of times: in its
// step's delta, once in its segment's anchor and at most once in a full
// checkpoint (one per 4096 steps) — linear in the thread, where a full
// checkpoint every 64 steps would store n²/128 items. A cold load reads
// one segment with one List and the anchors behind it.
func TestSegmentedCheckpointsStayLinear(t *testing.T) {
	if testing.Short() {
		t.Skip("long thread")
	}
	const steps = 4200
	item := strings.Repeat("y", 100)
	items := kernel.NewReducedChannel("items", kernel.Append[string]).
		WithClone(slices.Clone[[]string]).
		WithAppendTail(func(old, upd []string, _ bool) ([]string, []string, bool) {
			return append(slices.Clone(old), upd...), upd, true
		})
	loop := func() *kernel.Graph {
		return kernel.New(count, items).
			AddNode("step", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
				return kernel.Update(count.Set(1), items.Set([]string{item})), nil
			}).
			AddEdge(kernel.START, "step").
			AddConditionalEdges("step", func(s kernel.State) string {
				if count.Get(s) >= steps {
					return kernel.END
				}
				return "step"
			}, "step", kernel.END)
	}
	saver := &readCounter{Memory: checkpoint.NewMemory()}
	r := must(t, loop(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(steps+10))
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(0))); err != nil {
		t.Fatal(err)
	}
	raw, _ := saver.Memory.List(ctx, "t", 0)
	stored, full, anchors, maxDepth := 0, 0, 0, 0
	for _, cp := range raw {
		b, _ := json.Marshal(cp)
		stored += len(b)
		switch {
		case cp.Base == "":
			full++
		case cp.Base != cp.ParentID:
			anchors++
		}
		maxDepth = max(maxDepth, cp.Depth)
	}
	if full != 2 || anchors != steps/64-1 || maxDepth >= 128 {
		t.Fatalf("%d full, %d anchors, depth %d", full, anchors, maxDepth)
	}
	// ≈ 2.7 MB (items in deltas, anchors and one 4096-item full, plus
	// per-checkpoint overhead); a full checkpoint every 64 steps: ≈ 16 MB
	if stored > 4_000_000 {
		t.Fatalf("stored %d bytes for %d steps", stored, steps)
	}
	kernel.DropResolved()
	saver.gets, saver.lists = 0, 0
	cold := must(t, loop(), kernel.WithCheckpointer(saver))
	s, err := cold.GetState(ctx, kernel.Thread("t"))
	if err != nil || len(items.Get(s.State)) != steps {
		t.Fatalf("cold: %v %d", err, len(items.Get(s.State)))
	}
	if saver.lists != 1 || saver.gets > 1+64 {
		t.Fatalf("cold load: %d gets, %d lists", saver.gets, saver.lists)
	}
}

// Threads stored before segmenting (a full checkpoint every 64th, every
// delta against its parent) read and continue: new checkpoints segment
// from where the old chain stands.
func TestUnsegmentedChainsContinue(t *testing.T) {
	saver := checkpoint.NewMemory()
	id := func(k int) string { return fmt.Sprint("old-", k) }
	var all []string
	for k := 0; k <= 70; k++ {
		all = append(all, fmt.Sprintf("%q", fmt.Sprint("i", k)))
		cp := checkpoint.Checkpoint{ThreadID: "t", ID: id(k), Step: k, Source: checkpoint.SourceLoop}
		if k > 0 {
			cp.ParentID = id(k - 1)
		}
		if k%64 == 0 {
			cp.Values = map[string]json.RawMessage{"count": json.RawMessage(fmt.Sprint(k)), "items": json.RawMessage("[" + strings.Join(all, ",") + "]")}
		} else {
			cp.Base, cp.Depth = id(k-1), k%64
			cp.Values = map[string]json.RawMessage{"count": json.RawMessage(fmt.Sprint(k))}
			cp.Appended = map[string]json.RawMessage{"items": json.RawMessage("[" + all[k] + "]")}
		}
		if err := saver.Put(ctx, cp); err != nil {
			t.Fatal(err)
		}
	}
	items := kernel.NewReducedChannel("items", kernel.Append[string])
	g := kernel.New(count, items).
		AddNode("step", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			return kernel.Update(count.Set(1), items.Set([]string{fmt.Sprint("i", count.Get(s)+1)})), nil
		}).
		AddEdge(kernel.START, "step").
		AddConditionalEdges("step", func(s kernel.State) string {
			if count.Get(s) >= 200 {
				return kernel.END
			}
			return "step"
		}, "step", kernel.END)
	kernel.DropResolved()
	r := must(t, g, kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(300))
	s, err := r.GetState(ctx, kernel.Thread("t"))
	if err != nil || len(items.Get(s.State)) != 71 || count.Get(s.State) != 70 {
		t.Fatalf("old chain: %v %d", err, len(items.Get(s.State)))
	}
	res, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values())
	if err != nil {
		t.Fatal(err)
	}
	got := items.Get(res.State)
	if len(got) != 201 || got[200] != "i200" {
		t.Fatalf("continued: %d %v", len(got), got[len(got)-1])
	}
	raw, _ := saver.List(ctx, "t", 0)
	anchors := 0
	for _, cp := range raw {
		if cp.Base != "" && cp.Base != cp.ParentID {
			anchors++
			if cp.Step%64 != 0 {
				t.Fatalf("anchor at step %d", cp.Step)
			}
		}
		if cp.Step > 70 && cp.Base == "" {
			t.Fatalf("full checkpoint at step %d", cp.Step)
		}
	}
	if anchors != 2 { // steps 128 and 192
		t.Fatalf("%d anchors", anchors)
	}
	kernel.DropResolved()
	cold := must(t, g, kernel.WithCheckpointer(saver))
	h, err := cold.History(ctx, "t", 0)
	if err != nil || len(h) != len(raw) || len(items.Get(h[0].State)) != 201 || len(items.Get(h[len(h)-1].State)) != 1 {
		t.Fatalf("cold history: %v %d/%d", err, len(h), len(raw))
	}
}

func TestResolvedCacheIsolatedBySaver(t *testing.T) {
	s1 := checkpoint.NewMemory()
	s2 := checkpoint.NewMemory()
	for i, s := range []*checkpoint.Memory{s1, s2} {
		val := json.RawMessage(fmt.Sprintf("%d", (i+1)*10))
		if err := s.Put(ctx, checkpoint.Checkpoint{
			ThreadID: "shared-thread",
			ID:       "same-cp-id",
			Step:     1,
			Source:   checkpoint.SourceLoop,
			Values:   map[string]json.RawMessage{"count": val},
		}); err != nil {
			t.Fatal(err)
		}
	}
	g := kernel.New(count).AddNode("noop", func(context.Context, kernel.State) (*kernel.Command, error) { return nil, nil }).AddEdge(kernel.START, "noop")
	r1 := must(t, g, kernel.WithCheckpointer(s1))
	r2 := must(t, g, kernel.WithCheckpointer(s2))

	snap1, err := r1.GetState(ctx, kernel.Thread("shared-thread"))
	if err != nil || count.Get(snap1.State) != 10 {
		t.Fatalf("saver 1: %v count=%d", err, count.Get(snap1.State))
	}
	snap2, err := r2.GetState(ctx, kernel.Thread("shared-thread"))
	if err != nil || count.Get(snap2.State) != 20 {
		t.Fatalf("saver 2 contaminated by saver 1 cache: %v count=%d", err, count.Get(snap2.State))
	}
}
