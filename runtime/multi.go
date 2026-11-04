package runtime

import (
	"context"
	"fmt"
	"slices"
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
func (e *Engine) crossLoop() {
	defer e.wg.Done()
	tick := time.NewTicker(250 * time.Millisecond)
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
		if len(working) == 0 {
			continue
		}
		// a run executing here is aborted when its cancel was requested
		// elsewhere, it finished elsewhere, or another engine owns it now
		var stop []string
		_ = e.readTx(e.ctx, func(tx store.Tx) error {
			for id, sc := range working {
				r, err := tx.Runs().Get(e.ctx, sc, id)
				if err != nil {
					continue
				}
				if r.CancelRequested || store.TerminalRun(r.Status) || r.OwnerEpoch != 0 && r.OwnerEpoch != e.epoch {
					stop = append(stop, id)
				}
			}
			return nil
		})
		for _, id := range stop {
			e.cancelWork(id)
		}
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
