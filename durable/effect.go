package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/threads3/threads3/log"
)

// Verdict is the human or operator verdict for an effect whose outcome is
// unknown. Applied means the effect took place (Result optionally carries
// its outcome); otherwise the effect is run again. Note is stored for audit.
type Verdict struct {
	Applied bool   `json:"applied"`
	Result  any    `json:"result,omitempty"`
	Note    string `json:"note,omitempty"`
}

type effectConfig struct{ prepare func(context.Context) error }

// EffectOption configures one Effect. Options are constructed by
// EffectPrepare; the zero value is ignored.
type EffectOption struct{ apply func(*effectConfig) }

// EffectPrepare runs preparation only before a fresh effect start record.
// Preparation errors are returned directly and leave no started effect, making
// them retryable without outcome-unknown reconciliation.
func EffectPrepare(fn func(context.Context) error) EffectOption {
	return EffectOption{apply: func(c *effectConfig) { c.prepare = fn }}
}

// Effect runs a non-idempotent side effect exactly once. It writes and
// flushes a started record before fn runs and a finished record when fn
// returns. If recovery finds only the started record, execution pauses
// with StatusOutcomeUnknown until Reconcile writes a verdict.
func Effect[T any](c Ctx, name string, info any, fn func(context.Context) (T, error), opts ...EffectOption) (T, error) {
	var zero T
	if !c.valid() {
		return zero, systemf(errOutsideRun)
	}
	if fn == nil {
		return zero, systemf(errors.New("durable: nil effect"))
	}
	cfg := effectConfig{}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(&cfg)
		}
	}
	if err := c.Err(); err != nil {
		return zero, systemf(err)
	}
	key, err := c.key(name)
	if err != nil {
		return zero, systemf(err)
	}
	if err := c.ex.encounter(key, "effect"); err != nil {
		return zero, err
	}
	eh := c.ex.effectData(key)
	switch {
	case eh.Finished:
		return decodeOutcome[T](key, eh.Finish.Result, eh.Finish.Error)
	case eh.Reconciled:
		if eh.Reconcile.Verdict == log.ReconcileApplied {
			if len(eh.Reconcile.Result) == 0 {
				return zero, nil
			}
			var v T
			if err := json.Unmarshal(eh.Reconcile.Result, &v); err != nil {
				return zero, systemf(fmt.Errorf("durable: effect %q reconcile result: %w", key, err))
			}
			return v, nil
		}
		// A rerun verdict permits one fresh started record; fall through.
	case eh.Started:
		panic(pauseSignal{pending: Pending{Key: key, Unknown: true, Effect: eh.Start.Info}})
	}
	if cfg.prepare != nil {
		if err := cfg.prepare(c); err != nil {
			return zero, err
		}
	}
	if err := c.Err(); err != nil {
		return zero, systemf(err)
	}

	rawInfo, err := json.Marshal(info)
	if err != nil {
		return zero, systemf(fmt.Errorf("durable: effect %q info: %w", key, err))
	}
	if info == nil {
		rawInfo = nil
	}
	start, err := log.Effect.New(log.EffectData{Key: key, Phase: log.EffectPhaseStarted, Info: rawInfo})
	if err != nil {
		return zero, systemf(err)
	}
	if err := c.ex.appendRecord(context.WithoutCancel(c), start, true); err != nil {
		return zero, err
	}
	v, runErr := fn(Ctx{ctx: c.ctx, ex: c.ex, scope: key})
	if runErr != nil && cancelledByParent(c, runErr) {
		return zero, systemf(runErr)
	}
	if isSystemError(runErr) {
		return zero, runErr
	}
	var raw json.RawMessage
	if runErr == nil {
		raw, err = marshalResult(v)
		if err != nil {
			return zero, systemf(fmt.Errorf("durable: effect %q result: %w", key, err))
		}
	}
	finish, err := log.Effect.New(log.EffectData{
		Key: key, Phase: log.EffectPhaseFinished, Result: raw, Error: encodeError(runErr),
	})
	if err != nil {
		return zero, systemf(err)
	}
	if err := c.ex.appendRecord(context.WithoutCancel(c), finish, false); err != nil {
		return zero, err
	}
	return v, runErr
}

// Reconcile writes the verdict for an effect paused as outcome-unknown.
// Call Run again afterwards to continue execution.
func Reconcile(ctx context.Context, st log.Store, thread string, key string, v Verdict) error {
	if key == "" {
		return errors.New("durable: empty effect key")
	}
	var raw json.RawMessage
	if v.Result != nil {
		var err error
		raw, err = json.Marshal(v.Result)
		if err != nil {
			return fmt.Errorf("durable: reconcile %q result: %w", key, err)
		}
	}
	verdict := log.ReconcileRerun
	if v.Applied {
		verdict = log.ReconcileApplied
	}
	e, err := log.Reconcile.New(log.ReconcileData{Key: key, Verdict: verdict, Result: raw, Note: v.Note})
	if err != nil {
		return err
	}
	h, err := st.Open(ctx, thread, log.ReadWrite)
	if err != nil {
		return err
	}
	if _, err := h.Append(ctx, e); err != nil {
		h.Close()
		return err
	}
	if err := h.Flush(ctx); err != nil {
		h.Close()
		return err
	}
	return h.Close()
}
