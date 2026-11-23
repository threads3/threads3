package kernel_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/threads3/threads3/kernel"
	"github.com/threads3/threads3/kernel/checkpoint"
)

func TestWithUpcasterMigratesStateAndNodeNames(t *testing.T) {
	ctx := context.Background()
	saver := checkpoint.NewMemory()

	// Seed a legacy checkpoint written by v1 code: channel "old_score" and pending node "legacy_step".
	if err := saver.Put(ctx, checkpoint.Checkpoint{
		ThreadID: "t-old",
		ID:       "cp-v1",
		Step:     1,
		Source:   checkpoint.SourceLoop,
		Values:   map[string]json.RawMessage{"old_score": json.RawMessage(`21`)},
		Next:     []checkpoint.Task{{ID: "1:legacy_step:0", Node: "legacy_step"}},
	}); err != nil {
		t.Fatal(err)
	}

	// v2 graph uses channel "score" (doubled during migration) and renamed node "new_step".
	score := kernel.NewChannel[int]("score")
	done := kernel.NewChannel[bool]("done")
	g := kernel.New(score, done).
		AddNode("new_step", func(_ context.Context, s kernel.State) (*kernel.Command, error) {
			return kernel.Update(score.Set(score.Get(s)+1), done.Set(true)), nil
		}).
		AddEdge(kernel.START, "new_step")

	upcaster := func(cp checkpoint.Checkpoint) (checkpoint.Checkpoint, error) {
		if raw, ok := cp.Values["old_score"]; ok {
			var n int
			if err := json.Unmarshal(raw, &n); err != nil {
				return cp, err
			}
			delete(cp.Values, "old_score")
			b, _ := json.Marshal(n * 2)
			cp.Values["score"] = b
		}
		for i := range cp.Next {
			if cp.Next[i].Node == "legacy_step" {
				cp.Next[i].Node = "new_step"
			}
		}
		return cp, nil
	}

	r, err := g.Compile(kernel.WithCheckpointer(saver), kernel.WithUpcaster(upcaster))
	if err != nil {
		t.Fatal(err)
	}

	// GetState reflects migrated values immediately.
	snap, err := r.GetState(ctx, kernel.Thread("t-old"))
	if err != nil || score.Get(snap.State) != 42 {
		t.Fatalf("migrated GetState: err=%v score=%d", err, score.Get(snap.State))
	}

	// Continuing the legacy thread runs the renamed node against migrated state.
	res, err := r.Invoke(ctx, kernel.Thread("t-old"), nil)
	if err != nil || !done.Get(res.State) || score.Get(res.State) != 43 {
		t.Fatalf("migrated Invoke: err=%v done=%v score=%d", err, done.Get(res.State), score.Get(res.State))
	}
}
