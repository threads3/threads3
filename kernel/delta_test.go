package kernel_test

import (
	"context"
	"encoding/json"
	"fmt"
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
				if count.Get(s) >= 60 {
					return kernel.END
				}
				return "step"
			}, "step", kernel.END)
	}
	saver := checkpoint.NewMemory()
	r := must(t, loop(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(100))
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
		if cp.Depth >= 16 {
			t.Fatalf("delta chain too long: %d", cp.Depth)
		}
	}
	if full < 4 || full > 6 { // one full checkpoint per 16 steps
		t.Fatalf("%d full checkpoints of %d", full, len(raw))
	}
	// whole states would be ~ n²/2 × 2 KB ≈ 3.7 MB
	if stored > 800_000 {
		t.Fatalf("stored %d bytes for %d checkpoints", stored, len(raw))
	}
	kernel.DropResolved()
	cold := must(t, loop(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(100))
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
	if got := len(log.Get(coldH[0].State)); got != 60 {
		t.Fatalf("final log: %d", got)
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
				if count.Get(s)%40 == 0 {
					return kernel.END
				}
				return "step"
			}, "step", kernel.END)
	}
	r := must(t, g(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(100))
	if _, err := r.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(0))); err != nil {
		t.Fatal(err)
	}
	before, _ := saver.List(ctx, "t", 0)
	n, err := r.Prune(ctx, "t", 5)
	if err != nil || n == 0 {
		t.Fatalf("prune: %d %v", n, err)
	}
	after, _ := saver.List(ctx, "t", 0)
	if len(after) != len(before)-n || len(after) < 5 || len(after) > 5+16 {
		t.Fatalf("kept %d of %d", len(after), len(before))
	}
	kernel.DropResolved()
	cold := must(t, g(), kernel.WithCheckpointer(saver), kernel.WithRecursionLimit(100))
	h, err := cold.History(ctx, "t", 0)
	if err != nil || len(h) != len(after) || len(log.Get(h[0].State)) != 40 {
		t.Fatalf("history after prune: %v %d", err, len(h))
	}
	res, err := cold.Invoke(ctx, kernel.Thread("t"), kernel.Values(count.Set(0)))
	if err != nil || count.Get(res.State) != 80 {
		t.Fatalf("continue after prune: %v %v", err, res)
	}
}
