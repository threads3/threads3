package durable

import (
	"context"
	"errors"
	"fmt"

	"github.com/threads3/threads3/log"
)

// Child runs fn as an independent durable thread and records its result
// as a step of the parent. When the child pauses, the parent pauses too;
// answer the child thread directly, then run the parent again.
func Child[T any](c Ctx, name string, thread string, fn func(Ctx) (T, error)) (T, error) {
	var zero T
	if !c.valid() {
		return zero, systemf(errOutsideRun)
	}
	if fn == nil {
		return zero, systemf(errors.New("durable: nil child workflow"))
	}
	if thread == "" {
		return zero, systemf(errors.New("durable: empty child thread"))
	}
	if thread == c.ex.h.Header().ID {
		return zero, systemf(errors.New("durable: child thread is the parent thread"))
	}
	key, err := c.key(name)
	if err != nil {
		return zero, systemf(err)
	}
	if err := c.ex.encounter(key, "child"); err != nil {
		return zero, err
	}
	ch, chok := c.ex.childData(key)
	step, stepok := c.ex.stepData(key)
	if chok {
		if ch.Thread != thread {
			return zero, systemf(fmt.Errorf("%w: child %q recorded as thread %q, called with %q", ErrNondeterministic, key, ch.Thread, thread))
		}
	} else if !stepok {
		e, err := log.Child.New(log.ChildData{Key: key, Thread: thread})
		if err != nil {
			return zero, err
		}
		if err := c.ex.appendRecord(context.WithoutCancel(c), e, false); err != nil {
			return zero, err
		}
	}
	if stepok {
		return decodeOutcome[T](key, step.Result, step.Error)
	}

	res, err := Run[T](c, c.ex.store, thread, fn, runOptions(c.ex.cfg)...)
	if err != nil {
		var ue *userError
		if errors.As(err, &ue) {
			if aerr := appendStep(c, key, nil, encodeError(ue.err)); aerr != nil {
				return zero, aerr
			}
		}
		return zero, err
	}
	if res.Status != StatusDone {
		panic(pauseSignal{pending: Pending{
			Key: key, Child: thread, Unknown: res.Status == StatusOutcomeUnknown, Children: res.Pending,
		}})
	}
	raw, err := marshalResult(res.Out)
	if err != nil {
		return zero, systemf(fmt.Errorf("durable: child %q result: %w", key, err))
	}
	if err := appendStep(c, key, raw, nil); err != nil {
		return zero, err
	}
	return res.Out, nil
}

func runOptions(cfg runConfig) []RunOption {
	return []RunOption{
		WithDurability(cfg.durability), WithMultitask(cfg.multitask),
		WithMaxConcurrency(cfg.maxConcurrency), WithSnapshotEvery(cfg.snapshotEvery),
		WithCallbacks(cfg.callbacks...),
	}
}

// Version records the version chosen for a code change. Existing threads
// keep their recorded version; executions that were empty when this Run
// began use max, while pre-existing threads without a record use min
// (they may predate the change). Put a new version gate before the first
// suspension point when new threads must reliably select max. A recorded
// version outside [min, max] is nondeterministic.
func Version(c Ctx, changeID string, min, max int) int {
	if !c.valid() {
		panic(systemf(errOutsideRun))
	}
	if changeID == "" || min > max {
		panic(systemf(fmt.Errorf("durable: invalid version change %q [%d, %d]", changeID, min, max)))
	}
	key := "version:" + changeID
	if err := c.ex.encounter(key, "version"); err != nil {
		panic(err)
	}
	// The existence check must be atomic with the append. Parallel tool calls
	// can reach the same newly introduced pin before either worker has folded
	// its record; without this lock both append it and the thread becomes
	// unreadable as a duplicate version change.
	c.ex.versionMu.Lock()
	defer c.ex.versionMu.Unlock()
	if rec, ok := c.ex.versionData(changeID); ok {
		if rec.Version < min || rec.Version > max {
			panic(systemf(fmt.Errorf("%w: change %q recorded version %d outside [%d, %d]", ErrNondeterministic, changeID, rec.Version, min, max)))
		}
		return rec.Version
	}
	version := max
	if !c.ex.initialEmpty {
		version = min
	}
	e, err := log.VersionChange.New(log.VersionData{ChangeID: changeID, Min: min, Max: max, Version: version})
	if err != nil {
		panic(systemf(err))
	}
	if err := c.ex.appendRecord(context.WithoutCancel(c), e, false); err != nil {
		panic(systemf(err))
	}
	return version
}
