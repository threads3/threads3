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
