package serve

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/durable"
	"github.com/threads3/threads3/internal/jsonnum"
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

// decodeReconcileResult preserves the REST result contract: payloads with a
// result or entries member are an agent.ToolOutcome envelope, while simpler
// payloads are decoded as tool.Result. The raw JSON is never first decoded
// into an interface, preserving exact large integer spellings inside the
// typed result and entry payloads.
func decodeReconcileResult(raw json.RawMessage) (any, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil, err
	}
	// tool.Result has no result or entries member, while agent.ToolOutcome
	// carries the tool result and any middleware-owned entries under those
	// names. Either member therefore discriminates the envelope: an applied
	// error outcome can legitimately have no content, and middleware state is
	// meaningful even when the operator leaves the plain result empty.
	envelope := false
	mixed := false
	for name := range object {
		if strings.EqualFold(name, "result") || strings.EqualFold(name, "entries") {
			envelope = true
		} else {
			mixed = true
		}
	}
	// A flat tool.Result accidentally carrying entries is ambiguous: treating
	// it as an envelope would erase the flat content and error flag, while
	// treating it as a result would erase middleware state. Reject that shape
	// at admission instead of choosing which operator evidence to discard.
	if envelope && mixed {
		return nil, errors.New("reconcile result mixes a flat tool result with an outcome envelope")
	}
	if envelope {
		var outcome agent.ToolOutcome
		if err := json.Unmarshal(raw, &outcome); err != nil {
			return nil, err
		}
		if len(outcome.Entries) == 0 {
			// Nil and empty slices have identical ToolOutcome semantics. Force
			// the single representation produced by Agent.Reconcile for a plain
			// result so durable write-ID comparison cannot fail merely because a
			// retry spelled the empty wire slice as [] instead of null.
			outcome.Entries = nil
		}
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

func canonicalReconcileJSON(raw json.RawMessage) ([]byte, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	semantic, err := decodeReconcileResult(raw)
	if err != nil {
		return nil, err
	}
	// Agent.Reconcile stores a plain tool.Result in the ToolOutcome envelope
	// required for workflow replay. That envelope is representation, not a new
	// operator decision: when it carries no middleware entries, compare the
	// inner tool result so an exact client retry of the original plain verdict
	// is recognized as the same logical write.
	if outcome, ok := semantic.(agent.ToolOutcome); ok && len(outcome.Entries) == 0 {
		semantic = outcome.Result
	}
	wire, err := json.Marshal(semantic)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(wire))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("trailing JSON data")
	}
	return json.Marshal(jsonnum.CanonicalNumbers(value))
}

func sameQueuedReconcileWrite(stored log.ReconcileData, key string, verdict ReconcileVerdict) (bool, error) {
	want := log.ReconcileRerun
	if verdict.Applied {
		want = log.ReconcileApplied
	}
	if stored.Key != key || stored.Verdict != want || stored.Note != verdict.Note || stored.WriteID != verdict.WriteID {
		return false, nil
	}
	storedResult, err := canonicalReconcileJSON(stored.Result)
	if err != nil {
		return false, err
	}
	newResult, err := canonicalReconcileJSON(verdict.Result)
	if err != nil {
		return false, err
	}
	return bytes.Equal(storedResult, newResult), nil
}

// existingReconcileWrite looks up one logical write ID in the authoritative
// branch. Admission normally pins a queued verdict to the currently open
// outcome, but a client retry can arrive after the first worker already wrote
// that verdict and closed the outcome. Recognizing the same write here keeps
// such a retry admit-table as a durable no-op instead of turning at-least-once
// admission into a conflict merely because the first delivery succeeded.
func (s *Server) existingReconcileWrite(ctx context.Context, thread, key string, verdict ReconcileVerdict) (string, bool, error) {
	if verdict.WriteID == "" {
		return "", false, nil
	}
	h, err := s.cfg.Store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return "", false, err
	}
	all, err := log.All(ctx, h)
	leaf := h.Leaf()
	_ = h.Close()
	if err != nil {
		return "", false, err
	}
	path, err := log.Path(all, leaf)
	if err != nil {
		return "", false, err
	}
	for _, entry := range path {
		if !log.Reconcile.Is(entry) {
			continue
		}
		stored, err := log.Reconcile.Decode(entry)
		if err != nil {
			return "", false, err
		}
		if stored.WriteID != verdict.WriteID {
			continue
		}
		same, err := sameQueuedReconcileWrite(stored, key, verdict)
		if err != nil {
			return "", false, err
		}
		if !same || (verdict.EffectID != "" && verdict.EffectID != stored.EffectID) {
			return "", false, errConflict("reconcile write ID conflicts with an earlier verdict")
		}
		return stored.EffectID, true, nil
	}
	return "", false, nil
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
	if target, found, err := s.existingReconcileWrite(ctx, thread, in.Key, in.Verdict); err != nil {
		return err
	} else if found {
		in.Verdict.EffectID = target
		return nil
	}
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
