package kernel_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/threads3/framework/kernel"
	"github.com/threads3/framework/kernel/checkpoint"
)

// Journaled sub-steps run once: after the node pauses and is resumed, the
// re-run gets the recorded results instead of repeating the effects.
func TestJournalRunsSubStepsOnce(t *testing.T) {
	effects := 0
	g := kernel.New(log).
		AddNode("script", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			var got []string
			for i := 0; i < 2; i++ {
				raw, err := kernel.Journal(ctx, fmt.Sprint(i), func() (json.RawMessage, error) {
					effects++
					return json.Marshal(fmt.Sprintf("effect %d", i))
				})
				if err != nil {
					return nil, err
				}
				var s string
				_ = json.Unmarshal(raw, &s)
				got = append(got, s)
			}
			ok, err := kernel.InterruptAs[bool](ctx, "continue?")
			if err != nil {
				return nil, err
			}
			if !ok {
				got = append(got, "stopped")
			}
			return kernel.Update(log.Set(got)), nil
		}).
		AddEdge(kernel.START, "script")
	r := must(t, g, kernel.WithCheckpointer(checkpoint.NewMemory()))
	res, err := r.Invoke(ctx, kernel.Thread("j"), kernel.Values())
	if err != nil || len(res.Interrupts) != 1 || effects != 2 {
		t.Fatalf("first run: %v interrupts=%d effects=%d", err, len(res.Interrupts), effects)
	}
	res, err = r.Invoke(ctx, kernel.Thread("j"), kernel.Resume(true))
	if err != nil || effects != 2 || fmt.Sprint(log.Get(res.State)) != "[effect 0 effect 1]" {
		t.Fatalf("resumed: %v effects=%d log=%v", err, effects, log.Get(res.State))
	}
}

// Keyed pauses inside journaled sub-steps: the first sub-step's pause is
// skipped when the node runs again (its result is journaled), so ordered
// matching would hand its answer to the second pause. InterruptFor
// matches by key: each answer reaches its own pause.
func TestInterruptForMatchesAnswersByKey(t *testing.T) {
	ran := map[string]int{}
	g := kernel.New(log).
		AddNode("script", func(ctx context.Context, _ kernel.State) (*kernel.Command, error) {
			var got []string
			for _, k := range []string{"one", "two"} {
				raw, err := kernel.Journal(ctx, k, func() (json.RawMessage, error) {
					ok, err := kernel.InterruptForAs[bool](ctx, "approve:"+k, k+"?")
					if err != nil {
						return nil, err
					}
					if !ok {
						return json.Marshal(k + " rejected")
					}
					ran[k]++
					return json.Marshal(k + " ran")
				})
				if err != nil {
					return nil, err
				}
				var s string
				_ = json.Unmarshal(raw, &s)
				got = append(got, s)
			}
			return kernel.Update(log.Set(got)), nil
		}).
		AddEdge(kernel.START, "script")
	r := must(t, g, kernel.WithCheckpointer(checkpoint.NewMemory()))
	answer := func(res *kernel.Result, v bool) *kernel.Input {
		t.Helper()
		if len(res.Interrupts) != 1 {
			t.Fatalf("interrupts = %+v", res.Interrupts)
		}
		return kernel.ResumeEach(map[string]any{res.Interrupts[0].ID: v})
	}
	res, err := r.Invoke(ctx, kernel.Thread("k"), kernel.Values())
	if err != nil {
		t.Fatal(err)
	}
	if res, err = r.Invoke(ctx, kernel.Thread("k"), answer(res, true)); err != nil {
		t.Fatal(err)
	}
	if res, err = r.Invoke(ctx, kernel.Thread("k"), answer(res, false)); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(log.Get(res.State)) != "[one ran two rejected]" || ran["one"] != 1 || ran["two"] != 0 {
		t.Fatalf("log=%v ran=%v", log.Get(res.State), ran)
	}
}
