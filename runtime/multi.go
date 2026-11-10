package runtime

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/threads3/framework/store"
)

// Multi-instance execution (design 20 F1). Runs are claimed with the
// existing version-CAS write and every run write is fenced on OwnerEpoch,
// so several engines can share a store; what this file adds is liveness:
// each engine heartbeats its epoch, and a live engine recovers the runs (and
// background-process leases) of epochs whose heartbeat expired.

func (e *Engine) liveness() (store.Liveness, error) {
	lv, ok := e.store.(store.Liveness)
	if !ok {
		return nil, fmt.Errorf("runtime: MultiInstance needs a store with liveness (PostgreSQL)")
	}
	return lv, nil
}

func (e *Engine) leaseTTL() time.Duration {
	if e.cfg.LeaseTTL > 0 {
		return e.cfg.LeaseTTL
	}
	return 30 * time.Second
}

// liveOthers returns the epochs of the other live engines (nil when not
// multi-instance: every foreign owner is a dead predecessor).
func (e *Engine) liveOthers(ctx context.Context) ([]int64, error) {
	if !e.cfg.MultiInstance {
		return nil, nil
	}
	lv, err := e.liveness()
	if err != nil {
		return nil, err
	}
	live, err := lv.LiveEpochs(ctx, e.now())
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(live, func(x int64) bool { return x == e.epoch }), nil
}

// ownedByLive reports whether a run belongs to another live engine.
func ownedByLive(run store.RunRecord, live []int64) bool {
	return run.OwnerEpoch != 0 && slices.Contains(live, run.OwnerEpoch)
}

// liveLoop heartbeats this engine's epoch and recovers dead engines' runs.
// Not part of wg: failing to heartbeat closes the engine, and Close waits
// on wg.
func (e *Engine) liveLoop(lv store.Liveness) {
	ttl := e.leaseTTL()
	tick := time.NewTicker(ttl / 3)
	defer tick.Stop()
	lastOK := e.now()
	for {
		select {
		case <-e.ctx.Done():
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = lv.Forget(ctx, e.epoch)
			cancel()
			return
		case <-tick.C:
		}
		if err := lv.Heartbeat(e.ctx, e.epoch, e.now().Add(ttl)); err != nil {
			e.log.Warn("engine heartbeat", "epoch", e.epoch, "err", err)
			if e.now().Sub(lastOK) >= ttl {
				// others may already treat this epoch as dead and take its
				// runs: stop executing rather than race them
				e.log.Error("engine lease lost; closing", "epoch", e.epoch)
				go e.Close()
				return
			}
			continue
		}
		lastOK = e.now()
		e.recoverDead(lv)
	}
}

// crossLoop (multi-instance, design 20 F2) carries what happens on other
// engines to this one: watched runs are polled for new persisted events
// (publishRunEvents reads after the last fanned-out seq, so polling is
// idempotent and loses nothing), and runs executing here whose cancel was
// requested through another engine have their in-flight work aborted.
// With a store.Notifier (PostgreSQL LISTEN/NOTIFY) changed runs are
// handled as soon as they commit and the poll slows to a safety net.
func (e *Engine) crossLoop() {
	defer e.wg.Done()
	var listening atomic.Bool
	if n, ok := e.store.(store.Notifier); ok {
		e.wg.Add(1)
		go e.listenLoop(n, &listening)
	}
	every := func() time.Duration {
		if listening.Load() {
			return time.Duration(crossPollListening.Load())
		}
		return time.Duration(crossPoll.Load())
	}
	tick := time.NewTimer(every())
	defer tick.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-tick.C:
		}
		e.subsMu.Lock()
		watched := make(map[string]string, len(e.subScope))
		for id, sc := range e.subScope {
			watched[id] = sc
		}
		e.subsMu.Unlock()
		for id, sc := range watched {
			e.publishRunEvents(sc, id)
		}
		e.workMu.Lock()
		working := make(map[string]string, len(e.workScope))
		for id, sc := range e.workScope {
			working[id] = sc
		}
		e.workMu.Unlock()
		e.stopForeign(working)
		tick.Reset(every())
	}
}

// Cross-instance poll periods (ns) without / with change notifications.
var crossPoll, crossPollListening atomic.Int64

func init() {
	crossPoll.Store(int64(250 * time.Millisecond))
	crossPollListening.Store(int64(2 * time.Second))
}

// stopForeign aborts in-flight work of runs whose cancel was requested
// elsewhere, that finished elsewhere, or that another engine owns now.
func (e *Engine) stopForeign(working map[string]string) {
	if len(working) == 0 {
		return
	}
	var stop []string
	_ = e.readTx(e.ctx, func(tx store.Tx) error {
		for id, sc := range working {
			r, err := tx.Runs().Get(e.ctx, sc, id)
			if err != nil {
				continue
			}
			// a cancel from elsewhere re-queues the run (this engine's
			// worker of a running run with CancelRequested finalizes it at
			// its next boundary — aborting that one would strand the run)
			if r.CancelRequested && r.Status == store.RunQueued || store.TerminalRun(r.Status) || r.OwnerEpoch != 0 && r.OwnerEpoch != e.epoch {
				stop = append(stop, id)
			}
		}
		return nil
	})
	for _, id := range stop {
		e.cancelWork(id)
	}
	if len(stop) > 0 {
		e.notify() // the scheduler finalizes cancelled runs it owns
	}
}

// listenLoop follows the store's change notifications (reconnecting with
// backoff) and handles each changed run this engine watches or runs.
func (e *Engine) listenLoop(n store.Notifier, listening *atomic.Bool) {
	defer e.wg.Done()
	backoff := time.Second
	for e.ctx.Err() == nil {
		ch, err := n.Listen(e.ctx)
		if err != nil {
			e.log.Warn("change notifications unavailable; polling", "err", err)
		} else {
			listening.Store(true)
			backoff = time.Second
			for c := range ch {
				e.subsMu.Lock()
				sc, watched := e.subScope[c.RunID]
				e.subsMu.Unlock()
				if watched && sc == c.Scope {
					e.notifyPublish(c.Scope, c.RunID)
				}
				e.workMu.Lock()
				wsc, working := e.workScope[c.RunID]
				e.workMu.Unlock()
				if working && wsc == c.Scope {
					e.stopForeign(map[string]string{c.RunID: c.Scope})
				}
			}
			listening.Store(false)
		}
		select {
		case <-e.ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

// recoverDead re-queues (or parks for reconciliation) the runs of dead
// epochs and reaps their process leases; then forgets those epochs.
func (e *Engine) recoverDead(lv store.Liveness) {
	// owners that are not live are dead: expired heartbeats, engines that
	// closed (and forgot their epoch) mid-run, pre-multi-instance epochs
	live, err := e.liveOthers(e.ctx)
	if err != nil {
		return
	}
	dead, _ := lv.DeadEpochs(e.ctx, e.now())
	var runs []store.RunRecord
	if err := e.readTx(e.ctx, func(tx store.Tx) error {
		all, err := tx.Runs().ListByStatus(e.ctx, "", []string{store.RunQueued, store.RunRunning, store.RunDraining})
		for _, r := range all {
			if r.OwnerEpoch != 0 && r.OwnerEpoch != e.epoch && !slices.Contains(live, r.OwnerEpoch) {
				runs = append(runs, r)
			}
		}
		return err
	}); err != nil {
		e.log.Error("recover dead engines", "err", err)
		return
	}
	for _, r := range runs {
		if err := e.recoverRun(e.ctx, r); err != nil {
			e.log.Error("recover run of dead engine", "run", r.ID, "epoch", r.OwnerEpoch, "err", err)
			return // retried on the next tick; the epoch is kept until then
		}
	}
	if e.procs != nil && len(runs) > 0 {
		e.procs.recoverLeasesExcept(e.ctx, live)
	}
	for _, ep := range dead {
		_ = lv.Forget(e.ctx, ep)
	}
	if len(runs) > 0 {
		e.log.Info("recovered runs of dead engines", "runs", len(runs), "epochs", dead)
		e.notify()
	}
}

// pubPending coalesces notify-triggered publishes of one run.
type pubPending struct {
	queued, running atomic.Bool
}

// notifyPublish fans out the run's new persisted events for a change
// notification. A run's every committed write notifies, so bursts
// coalesce: while a read is queued or in flight, more notifications only
// set the flag and the running publish rereads once.
func (e *Engine) notifyPublish(scope, runID string) {
	e.pubMu.Lock()
	p := e.pubPend[runID]
	if p == nil {
		p = &pubPending{}
		e.pubPend[runID] = p
	}
	p.queued.Store(true)
	if p.running.Load() {
		e.pubMu.Unlock()
		return // the running publish re-reads
	}
	p.running.Store(true)
	e.pubMu.Unlock()
	go func() {
		for {
			for p.queued.Swap(false) {
				e.publishRunEvents(scope, runID)
			}
			e.pubMu.Lock()
			if p.queued.Load() {
				e.pubMu.Unlock()
				continue
			}
			delete(e.pubPend, runID)
			p.running.Store(false)
			e.pubMu.Unlock()
			return
		}
	}()
}
