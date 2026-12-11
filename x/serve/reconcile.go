package serve

import (
	"context"
	"encoding/json"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/tool"
)

// durableReconcileVerdict converts the serializable queue/REST verdict into
// the durable runtime type at the execution boundary. Keeping this conversion
// out of admission storage is deliberate: the queued bytes remain the exact
// operator input, while type reconstruction happens only in the worker that
// is about to write the audit verdict.
func durableReconcileVerdict(v ReconcileVerdict) (durable.Verdict, error) {
	out := durable.Verdict{Applied: v.Applied, Note: v.Note, WriteID: v.WriteID, EffectID: v.EffectID}
	if len(v.Result) == 0 {
		return out, nil
	}
	result, err := decodeReconcileResult(v.Result)
	if err != nil {
		return durable.Verdict{}, err
	}
	out.Result = result
	return out, nil
}

// decodeReconcileResult preserves the historical REST result contract: a
// middleware outcome with content or entries is an agent.ToolOutcome, while
// simpler payloads are decoded as tool.Result. The raw JSON is never first
// decoded into an interface, preserving exact large integer spellings.
func decodeReconcileResult(raw json.RawMessage) (any, error) {
	var outcome agent.ToolOutcome
	if err := json.Unmarshal(raw, &outcome); err == nil && (len(outcome.Result.Content) != 0 || len(outcome.Entries) != 0) {
		return outcome, nil
	}
	var result tool.Result
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, err
	}
	return result, nil
}

func validateReconcileInput(in ReconcileInput) error {
	if in.Key == "" {
		return errBadRequest("reconcile key is required")
	}
	if len(in.Verdict.Result) != 0 {
		if _, err := decodeReconcileResult(in.Verdict.Result); err != nil {
			return errBadRequest("invalid verdict.result")
		}
	}
	return nil
}

func copyReconcileInput(in ReconcileInput) *ReconcileInput {
	cp := in
	cp.Verdict.Result = append(json.RawMessage(nil), in.Verdict.Result...)
	return &cp
}

// currentOutcomeUnknownEffect returns the exact started-entry ID for the
// branch's current unresolved outcome of key. The fold mirrors the thread
// projection: a finish or reconcile closes the current attempt, while a rerun
// start replaces it with a new entry ID. Admitting a queued verdict only after
// resolving this ID is what keeps a delayed row from answering a different
// attempt that happens to reuse the same ordinal effect key.
func (s *Server) currentOutcomeUnknownEffect(ctx context.Context, thread, key string) (string, error) {
	h, err := s.cfg.Store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return "", err
	}
	all, err := log.All(ctx, h)
	_ = h.Close()
	if err != nil {
		return "", err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		return "", err
	}
	open := map[string]string{}
	for _, entry := range path {
		switch entry.Type {
		case log.Effect.Name():
			data, err := log.Effect.Decode(entry)
			if err != nil {
				return "", err
			}
			if data.Phase == log.EffectPhaseStarted {
				open[data.Key] = entry.ID
			} else {
				delete(open, data.Key)
			}
		case log.Reconcile.Name():
			data, err := log.Reconcile.Decode(entry)
			if err != nil {
				return "", err
			}
			delete(open, data.Key)
		}
	}
	id, ok := open[key]
	if !ok {
		return "", errConflict("effect is not outcome-unknown")
	}
	return id, nil
}

func (s *Server) resolveReconcileTarget(ctx context.Context, thread string, in *ReconcileInput) error {
	current, err := s.currentOutcomeUnknownEffect(ctx, thread, in.Key)
	if err != nil {
		return err
	}
	if in.Verdict.EffectID != "" && in.Verdict.EffectID != current {
		return errConflict("reconcile verdict targets a stale effect outcome")
	}
	in.Verdict.EffectID = current
	return nil
}
