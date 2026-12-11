package durable

import (
	"bytes"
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
	// WriteID, when set, uniquely identifies one logical verdict write. It is
	// needed because a rerun verdict may make the same effect key produce a new
	// outcome before an at-least-once queue redelivers the original write.
	WriteID string `json:"write_id,omitempty"`
	// EffectID, when set, identifies the exact started-effect entry being
	// answered. A rerun creates a new entry ID, so stale delayed verdicts are
	// rejected instead of deciding an outcome the operator never inspected.
	EffectID string `json:"effect_id,omitempty"`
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
		panic(pauseSignal{pending: Pending{Key: key, Unknown: true, Effect: eh.Start.Info, EffectID: eh.StartID}})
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
// Replaying exactly the same verdict is a no-op rather than an error, so an
// at-least-once queue worker can retry after crashing between the durable
// verdict write and its acknowledgement. A different verdict for the same
// effect remains a conflict because operator reconciliation is an immutable
// audit decision. Call Run again afterwards to continue execution.
func Reconcile(ctx context.Context, st log.Store, thread string, key string, v Verdict) (err error) {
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
	data := log.ReconcileData{Key: key, Verdict: verdict, Result: raw, Note: v.Note, WriteID: v.WriteID, EffectID: v.EffectID}
	e, err := log.Reconcile.New(data)
	if err != nil {
		return err
	}
	h, err := st.Open(ctx, thread, log.ReadWrite)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := h.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()

	// Like Resume, this imperative write sits outside workflow replay. Inspect
	// the current branch before appending so a retried exact verdict can be
	// filtered semantically even if its JSON object order or number spelling is
	// different. The append validation below remains the authoritative branch
	// reference check for the first write and for malformed histories.
	all, err := log.All(ctx, h)
	if err != nil {
		return err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return err
	}
	hist, _, err := loadHistory(path)
	if err != nil {
		return err
	}
	// A queue write ID is scoped to the whole branch, not merely to the current
	// effect state. A rerun verdict can legitimately make the same effect key
	// start again; redelivering the original write must then be a no-op rather
	// than auto-deciding that newer outcome without operator evidence.
	if data.WriteID != "" {
		for _, entry := range path {
			if !log.Reconcile.Is(entry) {
				continue
			}
			existing, err := log.Reconcile.Decode(entry)
			if err != nil {
				return fmt.Errorf("%w: stored reconcile verdict %q: %v", log.ErrCorrupt, key, err)
			}
			if existing.WriteID != data.WriteID {
				continue
			}
			same, err := sameReconcileData(existing, data)
			if err != nil {
				return fmt.Errorf("%w: stored reconcile verdict %q: %v", log.ErrCorrupt, key, err)
			}
			if same {
				return nil
			}
			return fmt.Errorf("%w: reconcile write %q conflicts with an earlier verdict", log.ErrInvalid, data.WriteID)
		}
	}
	if effect, ok := hist.effects[key]; ok && effect.Reconciled {
		same, err := sameReconcileData(effect.Reconcile, data)
		if err != nil {
			return fmt.Errorf("%w: stored reconcile verdict %q: %v", log.ErrCorrupt, key, err)
		}
		if same {
			return nil
		}
		return fmt.Errorf("%w: reconcile answers %q with a conflicting verdict", log.ErrInvalid, key)
	}
	if _, err := h.Append(ctx, e); err != nil {
		return err
	}
	return h.Flush(ctx)
}

func sameReconcileData(a, b log.ReconcileData) (bool, error) {
	if a.Key != b.Key || a.Verdict != b.Verdict || a.Note != b.Note || a.WriteID != b.WriteID || a.EffectID != b.EffectID {
		return false, nil
	}
	if len(a.Result) == 0 || len(b.Result) == 0 {
		return len(a.Result) == len(b.Result), nil
	}
	aCanonical, err := canonicalJSONValue(a.Result)
	if err != nil {
		return false, err
	}
	bCanonical, err := canonicalJSONValue(b.Result)
	if err != nil {
		return false, err
	}
	return bytes.Equal(aCanonical, bCanonical), nil
}
