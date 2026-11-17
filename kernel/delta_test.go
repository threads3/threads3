package kernel_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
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
	stored, full := 0, 0
	for _, cp := range raw {
		b, _ := json.Marshal(cp)
		stored += len(b)
		if cp.Base == "" {
			full++
		}
		if cp.Depth >= 64 {
			t.Fatalf("delta chain too long: %d", cp.Depth)
		}
	}
	if full < 2 || full > 4 { // one full checkpoint per 64 steps
		t.Fatalf("%d full checkpoints of %d", full, len(raw))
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
		if _, full := cp.Values["items"]; full || len(cp.Appended["items"]) > 40 {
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
	if saver.gets != 1 || saver.lists != 1 {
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
	if len(after) != len(before)-n || len(after) < 5 || len(after) > 5+64 {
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
