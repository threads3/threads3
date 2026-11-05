package runtime

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/threads3/framework/schema"
)

// watchTreeGrace bounds how long WatchTree follows descendants after the
// watched run ended.
const watchTreeGrace = 2 * time.Second

// WatchTree is Watch plus the live events of the run's descendants
// (sub-agents, graph agent nodes, js_eval task()), forwarded with
// Event.Path set to the call-id chain (design 22 F5). A child is followed
// from its child.started event (replayed from afterSeq: children started
// before it are not followed). The stream ends after the watched run (finished
// descendants drain, live ones get watchTreeGrace);
// descendants' own run.finished events carry a non-empty Path.
func (e *Engine) WatchTree(ctx context.Context, runID string, afterSeq int64) (<-chan schema.Event, error) {
	root, err := e.Watch(ctx, runID, afterSeq)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	out := make(chan schema.Event, watchBuffer)
	var wg sync.WaitGroup
	var forward func(ch <-chan schema.Event, path []string)
	forward = func(ch <-chan schema.Event, path []string) {
		defer wg.Done()
		for ev := range ch {
			ev.Path = path
			if ev.Type == schema.EventChildStarted {
				var d struct {
					CallID     string `json:"call_id"`
					ChildRunID string `json:"child_run_id"`
				}
				if json.Unmarshal(ev.Data, &d) == nil && d.ChildRunID != "" {
					if cch, err := e.Watch(ctx, d.ChildRunID, 0); err == nil {
						wg.Add(1)
						go forward(cch, append(slices.Clone(path), d.CallID))
					}
				}
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}
	rootDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer close(rootDone)
		forward(root, nil)
	}()
	allDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(allDone)
	}()
	go func() {
		// the watched run ended: finished descendants drain (a replay
		// reaches their run.finished); live ones are dropped after a grace
		<-rootDone
		select {
		case <-allDone:
		case <-time.After(watchTreeGrace):
			cancel()
			<-allDone
		}
		cancel()
		close(out)
	}()
	return out, nil
}
